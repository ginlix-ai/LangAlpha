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
        session.record(identifier.rawValue, failed: failed)
    }

    func node(_ id: String) throws -> Node {
        guard let node = try database().node(id) else { throw failure(.noSuchItem) }
        return node
    }

    // A later request can reach the server first. Read each folder in
    // order, allowing unrelated folders and local saves to proceed.
    private func reload(_ id: String) async throws {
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
            // A case-insensitive lookup may return a renamed folder's
            // children. Recover the path only through its stable entry ID.
            guard canRetry, folder.entryID != nil else { throw failure(.cannotSynchronize) }
            try await reload(folder.parent)
            guard try node(id).path != folder.path else { throw failure(.cannotSynchronize) }
            return try await fetchListing(id, canRetry: false)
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
            try await reload(file.parent)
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
            return try database().changes(id, from: anchor, document: target?.directory != true)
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
        let delta = try database().changes(id, from: anchor)
        // A later parent listing can retire a failed folder in this pass.
        // Its old path no longer needs a retry while a move is pending.
        if delta.0.isEmpty && delta.1.isEmpty {
            for (folder, error) in failures where try database().node(folder) != nil { throw error }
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
        let location = try database().node(updated?.id ?? node.id)?.parent ?? parent.id
        try await reload(location)
        return try database().reconciledSave(updated, replacing: node.id, refetch: refetch)
    }
}
