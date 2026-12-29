import NIOCore
import Synchronization

/// A value that one task waits for and somebody else provides. It is settled once: with the value, with an error, by
/// cancelling the waiting task or by a timeout.
final class CHPromise<Value: Sendable>: Sendable {
    private struct State {
        var result: Result<Value, any Error>?
        var continuation: CheckedContinuation<Void, Never>?
        var timer: Scheduled<Void>?
    }

    private let state = Mutex(State())

    /// Returns false if the promise was settled before. Then nobody gets the value, and the caller has to keep it.
    @discardableResult
    func settle(_ result: Result<Value, any Error>) -> Bool {
        let (isFirst, continuation, timer) = state.withLock { state in
            guard state.result == nil else { return (false, nil as CheckedContinuation<Void, Never>?, nil as Scheduled<Void>?) }
            state.result = result
            return (true, state.continuation.take(), state.timer.take())
        }
        timer?.cancel()
        continuation?.resume()
        return isFirst
    }

    /// Settles the promise with `error` unless that happens in time.
    func expire(after timeout: Duration, on eventLoop: any EventLoop, _ error: CHError) {
        let timer = eventLoop.scheduleTask(in: TimeAmount(timeout)) { _ = self.settle(.failure(error)) }
        let isSettled = state.withLock { state in
            if state.result == nil { state.timer = timer }
            return state.result != nil
        }
        if isSettled { timer.cancel() }
    }

    /// Waits for the value. May be called only once.
    func value() async throws -> Value {
        try await withTaskCancellationHandler {
            try await valueIgnoringCancellation()
        } onCancel: {
            settle(.failure(CancellationError()))
        }
    }

    /// For cleaning up, which has to happen in cancelled tasks too.
    func valueIgnoringCancellation() async throws -> Value {
        await withCheckedContinuation { continuation in
            let isSettled = state.withLock { state in
                if state.result == nil { state.continuation = continuation }
                return state.result != nil
            }
            if isSettled { continuation.resume() }
        }
        // The value is not handed over by the continuation but read under the lock. That is how the Thread Sanitizer
        // knows that the other task has finished writing it.
        return try state.withLock { $0.result! }.get()
    }
}

extension TimeAmount {
    /// Durations too long for a timer end up at about a hundred years.
    init(_ duration: Duration) {
        self = .nanoseconds(Int64(min(max(duration.seconds, 0), 3e9) * 1e9))
    }
}
