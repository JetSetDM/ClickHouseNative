import NIOCore
import Synchronization

/// Lets one task at a time through, in the order they came.
final class CHGate: Sendable {
    private struct State {
        var isLocked = false
        var waiters = CircularBuffer<CHPromise<Void>>()
    }

    private let state = Mutex(State())

    /// Waits for the turn of the caller. If its task is cancelled meanwhile, throws at once and gives up the place.
    func lock() async throws {
        try Task.checkCancellation()
        try await enter()?.value()
    }

    /// For cleaning up, which has to happen in cancelled tasks too.
    func lockIgnoringCancellation() async {
        try? await enter()?.valueIgnoringCancellation()
    }

    /// Returns nil if the gate was open.
    private func enter() -> CHPromise<Void>? {
        state.withLock { state in
            guard state.isLocked else {
                state.isLocked = true
                return nil
            }
            let turn = CHPromise<Void>()
            state.waiters.append(turn)
            return turn
        }
    }

    func unlock() {
        state.withLock { state in
            // Those who were cancelled do not take their turn.
            while let next = state.waiters.popFirst() {
                if next.settle(.success(())) { return }
            }
            state.isLocked = false
        }
    }
}
