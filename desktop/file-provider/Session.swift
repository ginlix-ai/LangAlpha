import CryptoKit
import FileProvider
import Foundation

// The containing app and extension share just this edition's directory.
// A random domain per connection keeps cached files out of the next login.
struct Lease: Codable {
    let account: String
    let computer: String
    let fingerprint: String
    let origin: String
    let token: String
    let expires: Int

    func matches(_ other: Lease) -> Bool {
        account == other.account && computer == other.computer &&
        fingerprint == other.fingerprint && origin == other.origin
    }
}

struct Session: Codable {
    let id: String
    let lease: Lease

    static var folder: URL {
        let group = Bundle.main.object(forInfoDictionaryKey: "FilesGroup") as! String
        return FileManager.default.containerURL(forSecurityApplicationGroupIdentifier: group)!
    }
    static var file: URL { folder.appendingPathComponent("session.json") }
    static func read() throws -> Session {
        try JSONDecoder().decode(Self.self, from: Data(contentsOf: file))
    }
    func save() throws {
        let previous = try? Self.read()
        try JSONEncoder().encode(self).write(to: Self.file, options: .atomic)
        try FileManager.default.setAttributes([.posixPermissions: 0o600], ofItemAtPath: Self.file.path)
        if let previous, previous.id == id, previous.lease.token != lease.token {
            try? FileManager.default.removeItem(at: previous.rejection)
        }
    }
    // The host can rotate a lease between the extension's token check
    // and its marker write. A late rejection must only affect that token.
    private var rejection: URL {
        Self.folder.appendingPathComponent(id).appendingPathComponent("rejected-" + digest(Data(lease.token.utf8)))
    }
    func markRejected() { try? Data().write(to: rejection, options: .atomic) }
    var needsRenewal: Bool { FileManager.default.fileExists(atPath: rejection.path) }

    // A barrier alone can finish while a particular upload is in error.
    // Never give the desktop the filename, contents or the underlying error.
    var failures: URL {
        Self.folder.appendingPathComponent(id).appendingPathComponent("failed")
    }
    var hasFailures: Bool {
        ((try? FileManager.default.contentsOfDirectory(atPath: failures.path)) ?? []).isEmpty == false
    }
    func record(_ identifier: String, failed: Bool) {
        let marker = failures.appendingPathComponent(digest(Data(identifier.utf8)))
        if failed {
            try? FileManager.default.createDirectory(at: failures, withIntermediateDirectories: true)
            try? Data().write(to: marker, options: .atomic)
        } else {
            try? FileManager.default.removeItem(at: marker)
        }
    }
    var domain: NSFileProviderDomain {
        let label = Bundle.main.object(forInfoDictionaryKey: "FilesLabel") as! String
        return NSFileProviderDomain(identifier: .init(id), displayName: label)
    }
}

func digest(_ data: Data) -> String {
    SHA256.hash(data: data).map { String(format: "%02x", $0) }.joined()
}
