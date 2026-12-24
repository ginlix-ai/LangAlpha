import FileProvider
import Foundation

// Invoked by the desktop main process. Credentials only cross stdin.
func disconnect(_ domains: [NSFileProviderDomain]) async throws {
    let fm = FileManager.default
    // If removal is interrupted, the next launch still needs to reconcile
    // the orphan domain even though its credentials are gone.
    let pending = Session.folder.appendingPathComponent("disconnecting")
    try Data().write(to: pending, options: .atomic)
    if fm.fileExists(atPath: Session.file.path) { try fm.removeItem(at: Session.file) }
    for domain in domains {
        _ = try await NSFileProviderManager.remove(domain, mode: .preserveDirtyUserData)
        if let id = UUID(uuidString: domain.identifier.rawValue) {
            let metadata = Session.folder.appendingPathComponent(id.uuidString)
            if fm.fileExists(atPath: metadata.path) { try fm.removeItem(at: metadata) }
        }
    }
    try fm.removeItem(at: pending)
}

func command() async throws -> String {
    let operation = CommandLine.arguments.last
    if operation == "configured" {
        let pending = Session.folder.appendingPathComponent("disconnecting")
        return [Session.file, pending].contains { FileManager.default.fileExists(atPath: $0.path) } ? "yes" : "no"
    }
    let domains = try await NSFileProviderManager.domains()
    if operation == "disconnect" {
        try await disconnect(domains)
        return "off"
    }
    if FileManager.default.fileExists(atPath: Session.folder.appendingPathComponent("disconnecting").path) {
        try await disconnect(domains)
        return operation == "binding" ? "null" : "off"
    }
    let existing = try? Session.read()
    if operation == "binding" {
        guard let existing else {
            if !domains.isEmpty { try await disconnect(domains) }
            return "null"
        }
        let lease = existing.lease
        guard let current = domains.first(where: { $0.identifier.rawValue == existing.id }) else {
            try await disconnect(domains)
            return "null"
        }
        let binding: [String: Any] = [
            "state": current.userEnabled ? "on" : "approval", "failed": existing.hasFailures,
            "account": lease.account, "computer": lease.computer, "origin": lease.origin,
            "fingerprint": lease.fingerprint, "expires": existing.needsRenewal ? 0 : lease.expires,
        ]
        return String(decoding: try JSONSerialization.data(withJSONObject: binding), as: UTF8.self)
    }
    if operation == "status" {
        guard let session = existing,
              let domain = domains.first(where: { $0.identifier.rawValue == session.id })
        else { return "off" }
        return domain.userEnabled ? "on" : "approval"
    }
    if operation == "connect" {
        let input = FileHandle.standardInput.readDataToEndOfFile()
        let lease = try JSONDecoder().decode(Lease.self, from: input)
        guard lease.expires > Int(Date().timeIntervalSince1970) else { return "expired" }
        let current = domains.first { $0.identifier.rawValue == existing?.id }
        if let current, let existing, existing.lease.matches(lease) {
            try Session(id: existing.id, lease: lease).save()
            if current.userEnabled, let manager = NSFileProviderManager(for: current) {
                let expired = NSError(domain: NSFileProviderErrorDomain, code: NSFileProviderError.notAuthenticated.rawValue)
                try await manager.signalErrorResolved(expired)
                try await manager.signalEnumerator(for: .workingSet)
            }
            return current.userEnabled ? "on" : "approval"
        }
        try await disconnect(domains)
        let next = Session(id: UUID().uuidString, lease: lease)
        try next.save()
        do { try await NSFileProviderManager.add(next.domain) }
        catch { try? FileManager.default.removeItem(at: Session.file); throw error }
        let added = try await NSFileProviderManager.domains().first { $0.identifier == next.domain.identifier }
        return added?.userEnabled == true ? "on" : "approval"
    }
    guard let session = existing, let manager = NSFileProviderManager(for: session.domain) else { return "off" }
    switch operation {
    case "refresh": try await manager.signalEnumerator(for: .workingSet)
    case "settle": try await manager.waitForChanges(below: .rootContainer)
    case "root": return try await manager.getUserVisibleURL(for: .rootContainer).path
    default: return "unknown"
    }
    return "on"
}

Task {
    do { print(try await command()); exit(0) }
    catch {
        let failure = error as NSError
        fputs("\(failure.domain) \(failure.code)\n", stderr)
        exit(1)
    }
}
dispatchMain()
