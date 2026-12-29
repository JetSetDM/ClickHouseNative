import NIOCore
import Synchronization

/// Buffers decoded responses with backpressure: disables socket autoRead past the high watermark
/// so a slow consumer doesn't exhaust memory.
final class CHResponseQueue: Sendable {
    // Bytes of decoded data.
    private static let highWatermark = 32 << 20
    private static let lowWatermark = 8 << 20

    private struct State {
        var responses = CircularBuffer<(response: CHResponse, size: Int)>()
        var size = 0
        var isPaused = false
        var isFinished = false
        var failure: (any Error)?
        /// Gets nil when the connection is closed.
        var waiter: CHPromise<CHResponse?>?
    }

    private let state = Mutex(State())
    private let channel: any Channel

    init(channel: any Channel) {
        self.channel = channel
    }

    func push(_ response: CHResponse) {
        let mustPause = state.withLock { state in
            // A waiter that was cancelled or timed out does not take the response.
            if let waiter = state.waiter.take(), waiter.settle(.success(response)) { return false }
            let size = response.size
            state.responses.append((response, size))
            state.size += size
            guard !state.isPaused, state.size >= Self.highWatermark else { return false }
            state.isPaused = true
            return true
        }
        if mustPause { updateReading() }
    }

    // Marks the queue finished. Callers still drain buffered responses first, then get `error` once.
    func finish(throwing error: (any Error)? = nil) {
        state.withLock { state in
            guard !state.isFinished else { return }
            state.isFinished = true
            let result: Result<CHResponse?, any Error> = error.map { .failure($0) } ?? .success(nil)
            if state.waiter.take()?.settle(result) != true { state.failure = error }
        }
    }

    /// Returns nil when the connection is closed. Neither a timeout nor cancelling the task loses any responses.
    func next(timeout: Duration?, _ subject: String) async throws -> CHResponse? {
        if let response = takeBuffered() { return response }
        let promise = try state.withLock { state -> CHPromise<CHResponse?>? in
            // Something may have arrived since the first look.
            guard state.responses.isEmpty else { return nil }
            if let failure = state.failure.take() { throw failure }
            let promise = CHPromise<CHResponse?>()
            if state.isFinished { promise.settle(.success(nil)) } else { state.waiter = promise }
            return promise
        }
        // A connection is read by one task at a time, so the response is still there.
        guard let promise else { return takeBuffered() }
        if let timeout {
            promise.expire(after: timeout, on: channel.eventLoop, .timeout("Timed out after \(timeout) waiting for \(subject)"))
        }
        return try await promise.value()
    }

    /// The next response if it has arrived already.
    func takeBuffered() -> CHResponse? {
        let (response, mustResume) = state.withLock { state -> (CHResponse?, Bool) in
            guard let (response, size) = state.responses.popFirst() else { return (nil, false) }
            state.size -= size
            guard state.isPaused, state.size <= Self.lowWatermark else { return (response, false) }
            state.isPaused = false
            return (response, true)
        }
        if mustResume { updateReading() }
        return response
    }

    /// Pausing happens on the event loop and resuming on any thread. Both go through the event loop and look at the
    /// latest state there, so a late resume cannot undo a newer pause.
    private func updateReading() {
        channel.eventLoop.execute {
            let isPaused = self.state.withLock { $0.isPaused }
            self.channel.setOption(.autoRead, value: !isPaused).whenFailure { _ in }
        }
    }
}

extension CHResponse {
    /// Bytes in memory, roughly.
    var size: Int {
        // The constant ensures that a flood of tiny or non-data packets still trips backpressure.
        switch self {
        case .data(let block), .totals(let block), .extremes(let block): return 1_024 + block.byteCount
        default: return 1_024
        }
    }
}
