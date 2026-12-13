import FileProvider
import os

@main
struct FetchTests {
    static func wait(until ready: () -> Bool) async throws {
        for _ in 0..<500 {
            if ready() { return }
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        fatalError("Fetch timed out")
    }

    // Hold success at the handoff. A competing cancel must not return
    // while the provider can still hand the file to the system.
    static func cancelDuringDelivery() async throws {
        let url = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: url) }
        let delivering = OSAllocatedUnfairLock(initialState: false)
        let release = DispatchSemaphore(value: 0)
        let progress = fetchFile({
            try Data("ready".utf8).write(to: url)
            return (url, Node.root.item)
        }) { location, item, error in
            precondition(location == url && item != nil && error == nil)
            delivering.withLock { $0 = true }
            precondition(release.wait(timeout: .now() + 5) == .success)
        }
        try await wait { delivering.withLock { $0 } }
        raceCancellation(progress, release: release)
        try await wait { progress.completedUnitCount == 1 }
        precondition(FileManager.default.fileExists(atPath: url.path))
    }

    static func raceCancellation(_ progress: Progress, release: DispatchSemaphore) {
        let started = DispatchSemaphore(value: 0)
        let returned = DispatchSemaphore(value: 0)
        DispatchQueue.global().async {
            started.signal()
            progress.cancel()
            returned.signal()
        }
        precondition(started.wait(timeout: .now() + 5) == .success)
        let early = returned.wait(timeout: .now() + 0.1)
        release.signal()
        precondition(early == .timedOut, "Cancellation returned before success delivery finished")
        precondition(returned.wait(timeout: .now() + 5) == .success)
    }

    static func main() async throws {
        let domain = NSFileProviderDomain(identifier: .init(UUID().uuidString), displayName: "Test")
        let provider = Provider(domain: domain)
        let request = NSFileProviderRequest()
        _ = try provider.enumerator(for: .workingSet, request: request)
        _ = try provider.enumerator(for: .rootContainer, request: request)
        do {
            _ = try provider.enumerator(for: .trashContainer, request: request)
            fatalError("Accepted a trash request without trash support")
        } catch let error as CocoaError {
            precondition(error.code == .featureUnsupported)
        }
        try await cancelDuringDelivery()
        let url = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: url) }
        let pending = OSAllocatedUnfairLock(initialState: CheckedContinuation<Void, Never>?.none)
        let calls = OSAllocatedUnfairLock(initialState: 0)
        let progress = fetchFile({
            try Data("late".utf8).write(to: url)
            // Hold the file after the move, even if the transfer is cancelled.
            await withCheckedContinuation { resume in pending.withLock { $0 = resume } }
            return (url, Node.root.item)
        }) { location, item, error in
            precondition(location == nil && item == nil)
            let failure = error as NSError?
            precondition(failure?.domain == NSCocoaErrorDomain && failure?.code == NSUserCancelledError)
            calls.withLock { $0 += 1 }
        }
        try await wait { pending.withLock { $0 != nil } }
        progress.cancel()
        try await wait { calls.withLock { $0 == 1 } }
        pending.withLock { $0 }?.resume()
        try await wait { progress.completedUnitCount == 1 }
        precondition(calls.withLock { $0 == 1 })
        precondition(!FileManager.default.fileExists(atPath: url.path))
        print("Cancellation before and during file delivery passed")
    }
}
