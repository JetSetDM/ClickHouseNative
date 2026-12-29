import NIOCore
import Synchronization

/// Reads one query's response on demand while holding the connection.
final class CHResponseReader<Element: Sendable>: CHOpenResult {
    private enum Phase {
        case reading
        /// The response was read to its end; the last elements may still be in the buffer.
        case finished
        /// The rest of the result was dropped. Whoever goes on reading gets the reason, so that a part of a result
        /// is never taken for all of it.
        case stopped(any Error)
    }

    private struct State {
        var phase = Phase.reading
        var isBuffering = false
        var buffered = CircularBuffer<(element: Element, size: Int)>()
        var failure: (any Error)?
        /// The read in progress, to interrupt it.
        var receiving: Task<CHResponse?, any Error>?
        var isClaimed = false
    }

    private let connection: CHConnection
    private let transform: @Sendable (CHResponse) -> Element?
    private let onFinish: @Sendable ((any Error)?) async -> Void
    /// Shared by all results of the client.
    private let bufferedBytes: CHBufferedBytes
    // Serializes connection reads across next(), bufferRest(), and stop().
    private let readGate = CHGate()
    private let state = Mutex(State())
    /// Cheap to look at for every row.
    private let hasStopped = Atomic(false)

    /// - Parameter onFinish: Runs once when this query is done with the connection. Gets the error if there was one.
    init(
        connection: CHConnection,
        bufferedBytes: CHBufferedBytes,
        onFinish: @escaping @Sendable ((any Error)?) async -> Void,
        transform: @escaping @Sendable (CHResponse) -> Element?
    ) {
        self.connection = connection
        self.bufferedBytes = bufferedBytes
        self.onFinish = onFinish
        self.transform = transform
    }

    deinit {
        bufferedBytes.add(-state.withLock { state in state.buffered.reduce(0) { $0 + $1.size } })
    }

    /// Called by every iterator before its first read. Only one can read a result.
    func claim() throws {
        let isFirst = state.withLock { state in
            defer { state.isClaimed = true }
            return !state.isClaimed
        }
        guard isFirst else { throw CHError.resultAlreadyRead }
    }

    /// Returns nil at the end of the result.
    func next() async throws -> Element? {
        do {
            try await readGate.lock()
        } catch {
            stop()
            throw error
        }
        var element = takeBuffered()
        while element == nil, isReading {
            element = await readElement()?.element
        }
        readGate.unlock()
        try checkStopped()
        if element == nil, let failure = state.withLock({ $0.failure.take() }) { throw failure }
        return element
    }

    /// Throws if the result was stopped or the task is cancelled.
    func checkStopped() throws {
        if Task.isCancelled {
            stop()
            throw CancellationError()
        }
        guard hasStopped.load(ordering: .relaxed) else { return }
        if case .stopped(let reason) = state.withLock({ $0.phase }) { throw reason }
    }

    /// Drops what has not been delivered yet, tells the server to stop and frees the connection.
    func stop(_ reason: any Error = CancellationError()) {
        let (mustStopQuery, receiving, dropped) = state.withLock { state -> (Bool, Task<CHResponse?, any Error>?, Int) in
            let isReading: Bool
            switch state.phase {
            case .stopped: return (false, nil, 0)
            case .reading: isReading = true
            // The result was delivered in full, there is nothing to drop.
            case .finished where state.buffered.isEmpty: return (false, nil, 0)
            case .finished: isReading = false
            }
            state.phase = .stopped(reason)
            let dropped = state.buffered.reduce(0) { $0 + $1.size }
            state.buffered = CircularBuffer()
            hasStopped.store(true, ordering: .relaxed)
            return (isReading, state.receiving, dropped)
        }
        bufferedBytes.add(-dropped)
        guard mustStopQuery else { return }
        receiving?.cancel()
        Task {
            if case CHError.clientClosed = reason {
                // Nobody will use the connection again, so there is no need to wait for the server.
                connection.abandon()
            } else {
                try? await connection.cancel()
                await readGate.lockIgnoringCancellation()
                _ = try? await connection.drain()
                readGate.unlock()
            }
            await onFinish(reason)
        }
    }

    func bufferRest(while isNeeded: @escaping @Sendable () -> Bool) {
        guard startBuffering() else { return }
        Task {
            // Somebody may start to wait just when the inner loop ends. Such a request was refused above.
            repeat {
                while isReading, isNeeded() {
                    await readGate.lockIgnoringCancellation()
                    if isReading, let (element, size) = await readElement() {
                        let isKept = state.withLock { state in
                            if case .stopped = state.phase { return false }
                            state.buffered.append((element, size))
                            return true
                        }
                        if isKept { bufferedBytes.add(size) }
                    }
                    readGate.unlock()
                }
                state.withLock { $0.isBuffering = false }
            } while isNeeded() && startBuffering()
        }
    }

    private func startBuffering() -> Bool {
        state.withLock { state in
            guard case .reading = state.phase, !state.isBuffering else { return false }
            state.isBuffering = true
            return true
        }
    }

    private func readElement() async -> (element: Element, size: Int)? {
        // A task of its own can be interrupted by `stop`, which may come from anywhere.
        let receiving = state.withLock { state -> Task<CHResponse?, any Error>? in
            guard case .reading = state.phase else { return nil }
            let task = Task { [connection] in try await connection.receive() }
            state.receiving = task
            return task
        }
        guard let receiving else { return nil }
        let result = await withTaskCancellationHandler { await receiving.result } onCancel: { receiving.cancel() }
        state.withLock { $0.receiving = nil }
        do {
            switch try result.get() {
            case .endOfStream:
                await finish(nil)
                return nil
            case .exception(let error): throw CHError.server(error)
            case nil: throw CHError.connection("The server closed the connection before the end of the result")
            case let response?: return transform(response).map { ($0, response.size) }
            }
        } catch is CancellationError {
            stop()
        } catch {
            await finish(error)
        }
        return nil
    }

    private func finish(_ error: (any Error)?) async {
        let isFirst = state.withLock { state in
            guard case .reading = state.phase else { return false }
            state.phase = .finished
            state.failure = error
            return true
        }
        if isFirst { await onFinish(error) }
    }

    private var isReading: Bool {
        state.withLock { if case .reading = $0.phase { true } else { false } }
    }

    private func takeBuffered() -> Element? {
        guard let (element, size) = state.withLock({ $0.buffered.popFirst() }) else { return nil }
        bufferedBytes.add(-size)
        return element
    }
}

/// Held by a result. Stops the query when the result is dropped without being iterated.
final class CHResultOwner<Element: Sendable>: Sendable {
    let reader: CHResponseReader<Element>

    init(_ reader: CHResponseReader<Element>) {
        self.reader = reader
    }

    deinit { reader.stop() }
}

/// Held by an iterator. Stops the query when the loop ends, even if the result itself is stored somewhere.
/// Keeps the result alive too: in `for try await row in try await client.query(sql)` nothing else does.
final class CHIterationOwner<Element: Sendable>: Sendable {
    private let result: CHResultOwner<Element>
    private let hasClaimed = Atomic(false)

    init(_ result: CHResultOwner<Element>) {
        self.result = result
    }

    func next() async throws -> Element? {
        if !hasClaimed.exchange(true, ordering: .relaxed) {
            do {
                try result.reader.claim()
            } catch {
                hasClaimed.store(false, ordering: .relaxed)
                throw error
            }
        }
        return try await result.reader.next()
    }

    func checkStopped() throws {
        try result.reader.checkStopped()
    }

    deinit {
        // An iterator that was refused must not stop the one that is reading.
        if hasClaimed.load(ordering: .relaxed) { result.reader.stop() }
    }
}
