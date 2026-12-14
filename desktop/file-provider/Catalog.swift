import FileProvider

actor Catalog {
    let files: Files
    private let domainID: String
    private var store: CatalogStore?
    private var reloads = [String: Task<Void, Error>]()

    init(domain: NSFileProviderDomain) {
        let id = domain.identifier.rawValue
        domainID = id
        files = Files {
            guard let session = try? Session.read(), session.id == id else { throw failure(.notAuthenticated) }
            return session.lease
        }
    }

    private func database() throws -> CatalogStore {
        _ = try files.session()
        if let store { return store }
        guard let uuid = UUID(uuidString: domainID) else { throw failure(.notAuthenticated) }
        let url = Session.folder.appendingPathComponent(uuid.uuidString).appendingPathComponent("catalog.sqlite")
        let opened = try CatalogStore(url: url)
        store = opened
        return opened
    }

    func record(_ identifier: ID, failed: Bool) {
        guard let session = try? Session.read(), session.id == domainID else { return }
        if failed, (try? database().isDetached(identifier.rawValue)) == true { return }
        session.record(identifier.rawValue, failed: failed)
    }

    func node(_ id: String) throws -> Node {
        try database().requireNode(id)
    }

    private struct RenamedPath: Error { let path: String }

    private func reload(_ id: String, recovering: Set<String> = []) async throws {
        guard !recovering.contains(id) else { throw failure(.serverUnreachable) }
        do {
            try await queuedReload(id)
        } catch let change as RenamedPath {
            // Never wait on a different queue while owning a listing slot.
            // A concurrent move may already have corrected the path.
            let current = try node(id)
            if current.path == change.path {
                try await reload(current.parent, recovering: recovering.union([id]))
                guard try node(id).path != current.path else { throw failure(.cannotSynchronize) }
            }
            do { try await queuedReload(id) }
            catch is RenamedPath, is CatalogStore.FolderCycle { throw failure(.serverUnreachable) }
        } catch is CatalogStore.FolderCycle {
            // Release the failed listing's queue slot before requesting that ID again.
            try await Self.recoverAncestry(of: node(id)) { folder in
                try await self.queuedReload(folder)
                return try self.database().items(ID(folder))
            }
        }
    }

    // A replacement ancestor can have the same path and a different ID.
    // Follow names from the space root, but only retry the original folder.
    static func recoverAncestry(of target: Node, list: (String) async throws -> [Node]) async throws {
        guard let space = target.space, target.entryID != nil else { throw failure(.serverUnreachable) }
        do {
            try await followPath(space: space, path: target.path, id: target.id, list: list)
            _ = try await list(target.id)
        } catch is CatalogStore.FolderCycle, is RenamedPath {
            throw failure(.serverUnreachable)
        }
    }

    // Use a path only to discover parents. A namesake can never satisfy
    // the lookup, even if the entry moved again after the server replied.
    private static func followPath(space: String, path: String, id: String,
                                   list: (String) async throws -> [Node]) async throws {
        var parent = "space-" + space
        for component in path.unicodeScalars.split(separator: "/") {
            let children = try await list(parent)
            guard let child = children.first(where: { $0.name == String(component) }),
                  child.directory || child.id == id
            else { throw failure(.serverUnreachable) }
            parent = child.id
        }
        guard parent == id else { throw failure(.serverUnreachable) }
    }

    private func resolveMoves(_ pending: [Node]) async throws {
        guard !pending.isEmpty else { return }
        let start = try database().requestStart()
        let paths = try await files.locations(of: pending)
        var missing: [String] = []
        var found: [(Node, String)] = []
        for entry in pending {
            guard let key = entry.entryID, let path = paths[key] else { throw failure(.serverUnreachable) }
            if let path { found.append((entry, path)) }
            else { missing.append(entry.id) }
        }
        try database().confirmMissing(missing, since: start)
        // A single listing often recovers a whole group. Bound the work
        // per refresh, allowing a path already started to finish.
        var refreshed = [String: Bool]()
        var retry: Error?
        for (entry, path) in found {
            guard refreshed.count < 12 else { break }
            guard let space = entry.space, try database().node(entry.id)?.path != path else { continue }
            try Task.checkCancellation()
            do {
                try await Self.followPath(space: space, path: path, id: entry.id) { parent in
                    if refreshed[parent] == nil {
                        refreshed[parent] = false
                        try await self.reload(parent)
                        refreshed[parent] = true
                    }
                    guard refreshed[parent] == true else { throw failure(.serverUnreachable) }
                    return try self.database().items(ID(parent))
                }
            } catch { retry = error }
        }
        if let retry { throw retry }
    }

    // A later request can reach the server first. Read each folder in
    // order, allowing unrelated folders and local saves to proceed.
    private func queuedReload(_ id: String) async throws {
        try Task.checkCancellation()
        let previous = reloads[id]
        let task = Task {
            _ = await previous?.result
            try await fetchListing(id, canRetry: true)
        }
        reloads[id] = task
        defer { if reloads[id] == task { reloads[id] = nil } }
        // A queued fetch owns only its own task, never the preceding listing.
        try await withTaskCancellationHandler {
            try await task.value
        } onCancel: {
            task.cancel()
        }
    }

    private func fetchListing(_ id: String, canRetry: Bool) async throws {
        try Task.checkCancellation()
        let before = try database().requestStart()
        let folder = try node(id)
        var children: [Node]
        do {
            children = try await files.children(of: folder)
        } catch DriveListingError.parentPathChanged {
            guard folder.entryID != nil else { throw failure(.cannotSynchronize) }
            throw RenamedPath(path: folder.path)
        }
        if folder == .root {
            // An unavailable Drive must neither hide other roots nor evict
            // an existing subtree. Only an explicit empty listing removes it.
            let spaces = try? await files.children(of: .drive)
            let hadDrive = try database().node(Node.drive.id) != nil
            if spaces.map({ !$0.isEmpty }) ?? hadDrive { children.append(.drive) }
        }
        // A concurrent save only updated one child. Retry the whole
        // listing so its siblings' changes aren't silently discarded.
        try Task.checkCancellation()
        guard try database().replaceChildren(of: folder, with: children, since: before) else {
            guard canRetry else { throw failure(.serverUnreachable) }
            return try await fetchListing(id, canRetry: false)
        }
    }

    func download(_ id: String, version: Data?, to url: URL) async throws -> Node {
        let file = try node(id)
        guard version == nil || version == file.content else { throw failure(.versionNoLongerAvailable) }
        do {
            try await files.download(file, to: url)
            return file
        } catch let error as NSError {
            // A missing Drive blob says nothing about whether the entry
            // still exists. Only an unpinned open may follow its new head.
            let missingBlob = file.space != nil && error == failure(.noSuchItem)
            guard missingBlob || error == failure(.versionNoLongerAvailable) else { throw error }
            guard version == nil else { throw failure(.versionNoLongerAvailable) }
            // A move may already have retired the original folder.
            let parent = try database().lookup(id)?.parent ?? file.parent
            try await reload(parent)
            let current = try node(id)
            try await files.download(current, to: url)
            return current
        }
    }

    func list(_ id: ID) async throws -> [Node] {
        if id != .workingSet {
            let target = try node(id.rawValue)
            try await reload(target.directory ? target.id : target.parent)
            if !target.directory { return [try node(target.id)] }
        }
        return try database().items(id)
    }

    func anchor() throws -> NSFileProviderSyncAnchor { try database().anchor() }

    func changes(_ id: ID, from anchor: NSFileProviderSyncAnchor) async throws -> ([Item], [ID], NSFileProviderSyncAnchor) {
        if id != .workingSet {
            // A document subscription follows one ID, even if the parent
            // refresh also updates siblings or removes the document.
            let target = try database().node(id.rawValue)
            if let target { try await reload(target.directory ? target.id : target.parent) }
            return try database().changes(id, from: anchor, wasDocument: target?.directory == false)
        }

        // Each folder commits independently. Deliver confirmed revocations
        // even when an unrelated folder is offline. Never infer a deletion
        // from an unavailable listing. Retry failed folders in rotation.
        var failures: [(String, Error)] = []
        for folder in try database().refreshQueue() {
            guard try database().node(folder) != nil else { continue }
            do { try await reload(folder) }
            catch {
                failures.append((folder, error))
                try database().rotate(folder)
            }
        }
        var moveError: Error?
        do { try await resolveMoves(database().pendingMoves()) }
        catch { moveError = error }
        let delta = try database().changes(id, from: anchor)
        // A later parent listing can retire a failed folder in this pass.
        // Its old path no longer needs a retry while a move is pending.
        if delta.0.isEmpty && delta.1.isEmpty {
            for (folder, error) in failures where try database().node(folder) != nil { throw error }
            if let moveError { throw moveError }
        }
        return delta
    }

    func save(_ node: Node, from url: URL?, base: Data? = nil, creating: Bool) async throws -> (Item?, Bool) {
        let before = try database().requestStart()
        let parent = try self.node(node.parent)
        if !creating, try database().node(node.id) != node { throw failure(.cannotSynchronize) }
        let updated: Node?
        let refetch: Bool
        do {
            if !creating, let url, !node.acceptsEdit(base) {
                updated = try await files.confirmed(node, in: parent, from: url, creating: false)
                refetch = false
            } else {
                (updated, refetch) = try await files.save(node, in: parent, from: url, creating: creating)
            }
        } catch DriveListingError.parentPathChanged(let committedID) {
            // Only a successful create reply can supply the new identity.
            // Never adopt a namesake or send the mutation a second time.
            guard parent.entryID != nil, !creating || committedID != nil else {
                throw failure(.cannotSynchronize)
            }
            try await reload(parent.parent)
            let renamed = try self.node(parent.id)
            guard renamed.path != parent.path else { throw failure(.cannotSynchronize) }
            try await reload(parent.id)
            let saved = try self.node(committedID ?? node.id)
            guard saved.parent == parent.id, saved.path == (try renamed.child(node.name)).path,
                  saved.directory == (url == nil) else { throw failure(.cannotSynchronize) }
            if let url, try digest(Data(contentsOf: url, options: .mappedIfSafe)) != saved.version {
                throw failure(.cannotSynchronize)
            }
            return (saved.item, false)
        }
        if try database().save(updated, replacing: node.id, in: parent, since: before) {
            return (updated?.item, refetch)
        }
        // The server already committed. Follow a move by identity without
        // replaying the upload. Only an explicit removal permits nil success.
        if let updated, try database().isDetached(updated.id) {
            try await resolveMoves([updated])
        } else {
            let location = try database().node(updated?.id ?? node.id)?.parent ?? parent.id
            try await reload(location)
        }
        return try database().reconciledSave(updated, replacing: node.id, refetch: refetch)
    }
}
