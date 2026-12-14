import CryptoKit
import FileProvider
import UniformTypeIdentifiers

typealias ID = NSFileProviderItemIdentifier

func failure(_ code: NSFileProviderError.Code) -> NSError {
    NSError(domain: NSFileProviderErrorDomain, code: code.rawValue)
}
let denied = NSError(domain: NSPOSIXErrorDomain, code: Int(EACCES))

// Metadata only. Drive entry IDs survive renames. LiveFS addresses are paths
// under stable workspace IDs, never the user-visible workspace names.
struct Node: Codable, Equatable {
    var id: String
    var parent: String
    var name: String
    var path: String
    var space: String? = nil
    var entryID: String? = nil
    var version: String? = nil
    var contentHash: String? = nil
    var writable = false
    var size = 0
    var limit = 256 * 1024

    static let root = Node(id: ID.rootContainer.rawValue, parent: ID.rootContainer.rawValue,
                           name: "Files", path: "")
    static let drive = Node(id: "drive", parent: root.id, name: "Drive", path: "")
    var directory: Bool { version == nil }
    // File Provider caps each version at 128 bytes. State can change
    // the rendered file without changing its edit precondition.
    private var edit: Data { Data(SHA256.hash(data: Data((version ?? "folder").utf8))) }
    var content: Data {
        guard let contentHash else { return edit }
        return edit + Data(SHA256.hash(data: Data(contentHash.utf8)))
    }
    func acceptsEdit(_ base: Data?) -> Bool {
        guard version != nil, let base else { return false }
        return base.starts(with: edit)
    }
    var metadata: Data { Data(SHA256.hash(data: Data("\(parent)/\(name)/\(writable)".utf8))) }
    var item: Item { Item(self) }

    static func valid(_ segment: String) -> Bool {
        !segment.isEmpty && segment != "." && segment != ".." &&
            !segment.unicodeScalars.contains("/") && !segment.unicodeScalars.contains("\0") && segment.utf8.count <= 255
    }
    func child(_ segment: String, document: Bool = false) throws -> Node {
        guard directory, Self.valid(segment) else { throw denied }
        let next = path.isEmpty ? segment : path + "/" + segment
        // macOS keeps the old file when its ID is reused for a folder.
        // Preserve existing folder IDs and distinguish LiveFS documents.
        let prefix = document ? "document-" : "file-"
        return Node(id: prefix + digest(Data(next.utf8)), parent: id, name: segment,
                    path: next, space: space, writable: writable, limit: limit)
    }
}

final class Item: NSObject, NSFileProviderItem {
    let node: Node
    init(_ node: Node) { self.node = node }
    var itemIdentifier: ID { ID(node.id) }
    var parentItemIdentifier: ID { ID(node.parent) }
    var filename: String { node.name }
    var contentType: UTType {
        if node.directory { return .folder }
        return UTType(filenameExtension: (node.name as NSString).pathExtension) ?? .data
    }
    var documentSize: NSNumber? { node.directory ? nil : NSNumber(value: node.size) }
    var itemVersion: NSFileProviderItemVersion {
        .init(contentVersion: node.content, metadataVersion: node.metadata)
    }
    var capabilities: NSFileProviderItemCapabilities {
        if node.directory {
            return node.writable ? [.allowsContentEnumerating, .allowsAddingSubItems] : [.allowsContentEnumerating]
        }
        return node.writable && node.size <= node.limit ? [.allowsReading, .allowsWriting] : [.allowsReading]
    }
}

private struct Listing: Decodable {
    struct Row: Decodable {
        let name: String
        let type: String
        let version: String?
        let content_hash: String?
        let size: Int?
        let writable: Bool?
    }
    let entries: [Row]
    let writable: Bool
}
private struct Workspaces: Decodable {
    struct Workspace: Decodable { let id, name: String }
    let entries: [Workspace]
}
private struct Spaces: Decodable {
    struct Space: Decodable { let ref, name: String; let read_only: Bool; let max_bytes: Int }
    let spaces: [Space]
}
enum DriveListingError: Error { case parentPathChanged(String?) }

private struct DriveEntry: Decodable {
    let id, path, kind: String
    let size: Int
    let sha256: String?
    func node(in folder: Node, committed: Bool = false) throws -> Node {
        // A leading combining mark can join the separator in one Swift Character.
        guard let space = folder.space, let name = path.unicodeScalars.split(separator: "/").last else { throw denied }
        var result = try folder.child(String(name))
        guard kind == "folder" || sha256 != nil else { throw failure(.cannotSynchronize) }
        result.id = "entry-" + space + "-" + id
        guard result.path == path else { throw DriveListingError.parentPathChanged(committed ? result.id : nil) }
        result.entryID = id
        result.version = sha256
        result.size = size
        return result
    }
}
private struct Children: Decodable {
    let entries: [DriveEntry]
    let writable: Bool
    let max_bytes: Int
}
private struct DriveSaved: Decodable { let entry: DriveEntry }
private struct Saved: Decodable {
    let version: String?
    let size: Int?
    let as_sent: Bool?
    let content_hash: String?
    let removed: Bool?
}

// No cookie jar, disk cache, or cross-origin redirects for mount requests.
private final class Transport: NSObject, URLSessionTaskDelegate {
    static let shared = URLSession(configuration: .ephemeral, delegate: Transport(), delegateQueue: nil)
    func urlSession(_ session: URLSession, task: URLSessionTask,
                    willPerformHTTPRedirection response: HTTPURLResponse, newRequest request: URLRequest,
                    completionHandler: @escaping (URLRequest?) -> Void) { completionHandler(nil) }
}

struct Files {
    let session: () throws -> Lease

    private func request(_ endpoint: String, _ params: [String: String]) throws -> URLRequest {
        let lease = try session()
        guard lease.expires > Int(Date().timeIntervalSince1970),
              var url = URLComponents(string: lease.origin + "/api/v1/livefs/finder/" + endpoint)
        else { throw failure(.notAuthenticated) }
        url.percentEncodedQuery = URLComponentsQuery.encode(params)
        guard let target = url.url else { throw failure(.serverUnreachable) }
        var request = URLRequest(url: target, cachePolicy: .reloadIgnoringLocalCacheData, timeoutInterval: 30)
        request.setValue("Bearer " + lease.token, forHTTPHeaderField: "Authorization")
        request.httpShouldHandleCookies = false
        return request
    }

    private func check(_ response: URLResponse, for request: URLRequest) throws -> HTTPURLResponse {
        _ = try session() // The account may have changed during the request.
        guard let http = response as? HTTPURLResponse else { throw failure(.serverUnreachable) }
        switch http.statusCode {
        case 200...299: return http
        case 401:
            // A stopped computer loses its lease before the local clock
            // expects it. A late reply must not invalidate a newer token.
            if let current = try? Session.read(),
               request.value(forHTTPHeaderField: "Authorization") == "Bearer " + current.lease.token {
                current.markRejected()
            }
            throw failure(.notAuthenticated)
        case 403: throw denied
        case 404: throw failure(.noSuchItem)
        case 429, 500...599: throw failure(.serverUnreachable)
        default: throw failure(.cannotSynchronize)
        }
    }

    private func get<T: Decodable>(_ endpoint: String, _ params: [String: String] = [:]) async throws -> T {
        let req = try request(endpoint, params)
        let (data, response) = try await Transport.shared.data(for: req)
        _ = try check(response, for: req)
        return try JSONDecoder().decode(T.self, from: data)
    }

    func locations(of entries: [Node]) async throws -> [String: String?] {
        struct Locations: Decodable { let paths: [String: String?] }
        let ids = entries.compactMap(\.entryID)
        guard let space = entries.first?.space, entries.allSatisfy({ $0.space == space }),
              ids.count == entries.count else { throw failure(.cannotSynchronize) }
        do {
            let result: Locations = try await get("drive/locations", ["space": space, "ids": ids.joined(separator: ",")])
            guard Set(result.paths.keys) == Set(ids) else { throw failure(.serverUnreachable) }
            return result.paths
        } catch let error as NSError where error == failure(.noSuchItem) {
            // A rolling deployment can route to a worker without this endpoint.
            throw failure(.serverUnreachable)
        }
    }

    func children(of folder: Node) async throws -> [Node] {
        if folder.id == Node.drive.id {
            let listing: Spaces = try await get("drive/spaces")
            // Shared space IDs survive renames. A reused team name must
            // never redirect a pending save into a different space.
            return try listing.spaces.map { space in
                guard Node.valid(space.name),
                      space.ref == "personal" || UUID(uuidString: space.ref) != nil else { throw denied }
                return Node(id: "space-" + space.ref, parent: folder.id, name: space.name,
                            path: "", space: space.ref, writable: !space.read_only, limit: space.max_bytes)
            }
        }
        if let space = folder.space {
            var params = ["space": space, "path": folder.path]
            params["parent_id"] = folder.entryID
            let listing: Children = try await get("drive/children", params)
            var parent = folder
            parent.limit = listing.max_bytes
            parent.writable = folder.writable && listing.writable
            return try listing.entries.map { try $0.node(in: parent) }
        }
        if folder.path == "workspaces" {
            let listing: Workspaces = try await get("workspaces")
            return try listing.entries.map {
                var workspace = try folder.child($0.id)
                guard Node.valid($0.name) else { throw denied }
                workspace.name = $0.name
                return workspace
            }
        }

        let listing: Listing = try await get("list", ["path": folder.path])
        let nodes = try listing.entries.map { row -> Node in
            var node = try folder.child(row.name, document: row.type != "dir")
            if row.type == "dir" {
                node.writable = listing.writable || ["user/memory", "user/automations", "workflows"].contains(node.path)
                    || (folder.path.hasPrefix("workspaces/") && row.name == "memory")
            } else {
                guard let version = row.version else { throw failure(.cannotSynchronize) }
                node.version = version
                node.contentHash = row.content_hash
                node.size = row.size ?? 0
                node.writable = row.writable == true
            }
            return node
        }
        return nodes
    }

    private func matchesVersion(_ response: HTTPURLResponse, _ version: String) -> Bool {
        let tag = response.value(forHTTPHeaderField: "ETag")
        return tag == "\"\(version)\"" || tag == "W/\"\(version)\""
    }

    func download(_ node: Node, to destination: URL) async throws {
        try Task.checkCancellation()
        guard let version = node.version else { throw denied }
        let req: URLRequest
        if let space = node.space {
            req = try request("drive/content", ["space": space, "sha256": version])
        } else {
            req = try request("read", ["path": node.path])
        }
        let (tmp, response) = try await Transport.shared.download(for: req)
        defer { try? FileManager.default.removeItem(at: tmp) }
        try Task.checkCancellation()
        let http = try check(response, for: req)
        guard matchesVersion(http, version) else { throw failure(.versionNoLongerAvailable) }
        if let expected = node.contentHash, try digest(Data(contentsOf: tmp, options: .mappedIfSafe)) != expected {
            throw failure(.versionNoLongerAvailable)
        }
        try Task.checkCancellation()
        try FileManager.default.moveItem(at: tmp, to: destination)
    }

    // A lost reply can leave the server one version ahead of Finder.
    // Prove the same file already holds these bytes before acknowledging it.
    func confirmed(_ node: Node, in parent: Node, from file: URL, creating: Bool) async throws -> Node {
        guard let current = try await children(of: parent).first(where: { $0.path == node.path }),
              (creating || current.id == node.id), !current.directory, current.size <= node.limit,
              let size = try file.resourceValues(forKeys: [.fileSizeKey]).fileSize, size == current.size
        else { throw failure(.cannotSynchronize) }
        let bytes = try Data(contentsOf: file, options: .mappedIfSafe)
        if node.space != nil {
            guard digest(bytes) == current.version else { throw failure(.cannotSynchronize) }
        } else {
            let req = try request("read", ["path": current.path])
            let (remote, response) = try await Transport.shared.data(for: req)
            let http = try check(response, for: req)
            guard remote == bytes, current.contentHash.map({ $0 == digest(remote) }) ?? true,
                  let version = current.version,
                  matchesVersion(http, version) else {
                throw failure(.cannotSynchronize)
            }
        }
        return current
    }

    // Never acknowledge an overwrite against a newer version. A server
    // normalization asks File Provider to fetch the canonical bytes again.
    func save(_ node: Node, in parent: Node, from file: URL?, creating: Bool) async throws -> (Node?, Bool) {
        guard node.writable, !node.path.isEmpty else { throw denied }
        var params = ["path": node.path]
        if let space = node.space {
            params["space"] = space
            if creating && !parent.path.isEmpty {
                guard let id = parent.entryID else { throw failure(.cannotSynchronize) }
                params["parent_id"] = id
            } else if !creating {
                guard let id = node.entryID else { throw failure(.cannotSynchronize) }
                params["entry_id"] = id
            }
        }
        let folder = file == nil
        guard !folder || (creating && node.space != nil) else { throw denied }
        var req = try request(node.space == nil ? "write" : (folder ? "drive/mkdir" : "drive/write"), params)
        req.httpMethod = folder ? "POST" : "PUT"
        if creating { req.setValue("*", forHTTPHeaderField: "If-None-Match") }
        else if let version = node.version { req.setValue("\"\(version)\"", forHTTPHeaderField: "If-Match") }
        else { throw denied }
        let data: Data
        let response: URLResponse
        if let file {
            let size = try file.resourceValues(forKeys: [.fileSizeKey]).fileSize ?? 0
            guard size <= node.limit else { throw failure(.cannotSynchronize) }
            (data, response) = try await Transport.shared.upload(for: req, fromFile: file)
        } else {
            (data, response) = try await Transport.shared.data(for: req)
        }
        // A 412 on Drive create rejects the parent identity. Never adopt
        // a matching file from the replacement folder at the same path.
        let driveCreate = creating && node.space != nil
        if let file, let http = response as? HTTPURLResponse,
           http.statusCode == 409 || (http.statusCode == 412 && !driveCreate) {
            return (try await confirmed(node, in: parent, from: file, creating: creating), false)
        }
        _ = try check(response, for: req)
        if node.space != nil {
            let result = try JSONDecoder().decode(DriveSaved.self, from: data)
            guard creating || result.entry.id == node.entryID else { throw failure(.cannotSynchronize) }
            return (try result.entry.node(in: parent, committed: true), false)
        }
        let result = try JSONDecoder().decode(Saved.self, from: data)
        if result.removed == true { return (nil, false) }
        guard let version = result.version, let size = result.size else { throw failure(.cannotSynchronize) }
        var updated = node
        updated.version = version
        updated.contentHash = result.content_hash
        updated.size = size
        return (updated, result.as_sent != true)
    }
}

private enum URLComponentsQuery {
    static func encode(_ params: [String: String]) -> String? {
        var components = URLComponents()
        components.queryItems = params.map { URLQueryItem(name: $0.key, value: $0.value) }
        return components.percentEncodedQuery?.replacingOccurrences(of: "+", with: "%2B")
    }
}
