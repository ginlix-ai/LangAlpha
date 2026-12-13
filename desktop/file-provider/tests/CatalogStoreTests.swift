import FileProvider

private extension CatalogStore {
    func replaceChildren(of folder: Node, with children: [Node]) throws {
        let applied = try replaceChildren(of: folder, with: children, since: requestStart())
        precondition(applied)
    }
}

// Run without registering an extension or accessing the app group.
@main
struct CatalogStoreTests {
    private static func folderMoves(_ url: URL) throws {
        let space = Node(id: "space-personal", parent: Node.drive.id, name: "Personal", path: "", space: "personal")
        func entry(_ parent: Node, _ name: String, id: String) throws -> Node {
            var node = try parent.child(name)
            node.id = "entry-personal-" + id
            node.entryID = id
            return node
        }
        let a = try entry(space, "A", id: "a1"), b = try entry(space, "B", id: "b2")
        let original = try entry(a, "folder", id: "d3"), moved = try entry(b, "renamed", id: "d3")
        let nested = try entry(original, "nested", id: "d4")
        var leaf = try entry(nested, "leaf", id: "x5")
        leaf.version = "v1"
        let pending: NSFileProviderSyncAnchor
        do {
            let store = try CatalogStore(url: url)
            try store.replaceChildren(of: .root, with: [.drive])
            try store.replaceChildren(of: .drive, with: [space])
            try store.replaceChildren(of: space, with: [a, b])
            try store.replaceChildren(of: a, with: [original])
            try store.replaceChildren(of: original, with: [nested])
            try store.replaceChildren(of: nested, with: [leaf])
            try store.replaceChildren(of: b, with: [])
            // B refreshed before the move, while A's listing was outstanding.
            // A is last in this rotation. B still needs a turn after detachment.
            let held = try store.requestStart()
            for id in try store.refreshQueue() where id != a.id { try store.rotate(id) }
            try store.replaceChildren(of: b, with: [])
            let anchor = try store.anchor()
            let accepted = try store.replaceChildren(of: a, with: [], since: held)
            precondition(accepted)
            let source = try store.changes(ID(a.id), from: anchor)
            precondition(source.1 == [ID(original.id)])
            let batch = try store.changes(.workingSet, from: anchor)
            precondition(batch.0.isEmpty && batch.1.isEmpty)
            pending = batch.2
        }

        // The extension can restart between the source and destination.
        let store = try CatalogStore(url: url)
        let namesake = try entry(b, "folder", id: "other")
        try store.replaceChildren(of: b, with: [namesake, moved])
        let wrongChildren = try store.items(ID(namesake.id))
        precondition(wrongChildren.isEmpty)
        let delta = try store.changes(.workingSet, from: pending)
        let document = try store.changes(ID(leaf.id), from: pending, document: true)
        precondition(document.0.map(\.node.id) == [leaf.id] && document.1.isEmpty)
        let cached = try store.node(leaf.id)
        let queue = try store.refreshQueue()
        precondition(delta.1.isEmpty && delta.0.contains { $0.node == moved })
        precondition(cached?.path == "B/renamed/nested/leaf" && cached?.content == leaf.content)
        precondition(queue.contains(moved.id) && queue.contains(nested.id))

        // A delayed listing of A must not undo a newer validation under B.
        let held = try store.requestStart()
        let current = try entry(moved, "nested", id: "d4")
        try store.replaceChildren(of: moved, with: [current])
        let stale = try store.replaceChildren(of: a, with: [original], since: held)
        let stillThere = try store.node(leaf.id)
        precondition(!stale && stillThere == cached)

        // Destination first, then a genuine deletion and loss of access.
        try store.replaceChildren(of: a, with: [original])
        try store.replaceChildren(of: b, with: [namesake])
        let returned = try store.node(leaf.id)
        precondition(returned == leaf)
        try store.replaceChildren(of: a, with: [])
        let waiting = try store.changes(.workingSet, from: delta.2)
        precondition(waiting.1.isEmpty)
        try store.replaceChildren(of: .drive, with: [])
        let deleted = try store.changes(.workingSet, from: waiting.2)
        precondition(Set([original.id, nested.id, leaf.id]).isSubset(of: deleted.1.map(\.rawValue)))
        try store.replaceChildren(of: .drive, with: [space])
        try store.replaceChildren(of: space, with: [b])
        try store.replaceChildren(of: b, with: [moved])
        let revoked = try store.node(leaf.id)
        precondition(revoked == nil)

        // The same ID after a full rotation must enumerate from scratch.
        try store.replaceChildren(of: moved, with: [try entry(moved, "nested", id: "d4")])
        try store.replaceChildren(of: b, with: [])
        let beforeExpiry = try store.anchor()
        for id in try store.refreshQueue() { try store.rotate(id) }
        try store.replaceChildren(of: b, with: [])
        let expiredDelta = try store.changes(.workingSet, from: beforeExpiry)
        precondition(Set(expiredDelta.1.map(\.rawValue)) == [moved.id, nested.id])
        try store.replaceChildren(of: b, with: [moved])
        let expired = try store.node(nested.id)
        precondition(expired == nil)

        // A single listing can remove the old ancestor and promote a child.
        let inside = try entry(moved, "nested", id: "d4")
        try store.replaceChildren(of: moved, with: [inside])
        var file = try entry(inside, "leaf", id: "x5")
        file.version = "v2"
        try store.replaceChildren(of: inside, with: [file])
        let beforePromotion = try store.anchor()
        try store.replaceChildren(of: b, with: [try entry(b, "nested", id: "d4")])
        let source = try store.changes(ID(b.id), from: beforePromotion)
        precondition(source.1 == [ID(moved.id)])
        for id in try store.refreshQueue() { try store.rotate(id) }
        try store.replaceChildren(of: b, with: [try entry(b, "nested", id: "d4")])
        let promoted = try store.node(file.id)
        let changes = try store.changes(.workingSet, from: beforePromotion)
        let remaining = try store.refreshQueue()
        precondition(promoted?.path == "B/nested/leaf" && changes.1 == [ID(moved.id)] && remaining.contains(inside.id))
    }

    private static func fileMoves(_ url: URL) throws {
        let store = try CatalogStore(url: url)
        let space = Node(id: "space-personal", parent: Node.drive.id, name: "Personal", path: "", space: "personal")
        let a = try space.child("A"), b = try space.child("B")
        let x = Node(id: "entry-personal-x", parent: a.id, name: "x", path: "A/x",
                     space: "personal", entryID: "x", version: "v1")
        try store.replaceChildren(of: .root, with: [.drive])
        try store.replaceChildren(of: .drive, with: [space])
        try store.replaceChildren(of: space, with: [a, b])
        try store.replaceChildren(of: a, with: [x])
        try store.replaceChildren(of: b, with: [])

        // A second writer restores v1 before the v2 save reply arrives.
        let start = try store.requestStart()
        var updated = x
        updated.version = "v2"
        try store.replaceChildren(of: a, with: [x])
        let stale = try store.save(updated, replacing: x.id, in: a, since: start)
        let reply = try store.reconciledSave(updated, replacing: x.id, refetch: false)
        precondition(!stale && reply.0?.node == x && reply.1)
        let fresh = try store.save(updated, replacing: x.id, in: a, since: store.requestStart())
        precondition(fresh)

        let anchor = try store.anchor()
        try store.replaceChildren(of: a, with: [])
        let source = try store.changes(ID(a.id), from: anchor)
        let pending = try store.changes(.workingSet, from: anchor)
        let document = try store.changes(ID(x.id), from: anchor, document: true)
        precondition(source.1 == [ID(x.id)] && pending.1.isEmpty && document.1.isEmpty)
        var moved = updated
        moved.parent = b.id
        moved.path = "B/x"
        try store.replaceChildren(of: b, with: [moved])
        let found = try store.changes(.workingSet, from: pending.2)
        let open = try store.changes(ID(x.id), from: document.2, document: true)
        precondition(found.0.map(\.node) == [moved] && open.0.map(\.node) == [moved])
        try store.replaceChildren(of: b, with: [])
        let beforeExpiry = try store.anchor()
        for id in try store.refreshQueue() { try store.rotate(id) }
        try store.replaceChildren(of: b, with: [])
        let expired = try store.changes(ID(x.id), from: beforeExpiry, document: true)
        precondition(expired.1 == [ID(x.id)])
    }

    static func main() throws {
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: dir) }
        try folderMoves(dir.appendingPathComponent("moves.sqlite"))
        try fileMoves(dir.appendingPathComponent("files.sqlite"))
        let url = dir.appendingPathComponent("test.sqlite")
        let folder = try Node.drive.child("team")
        var child = try folder.child("plan.txt")
        child.version = "v1"
        var automation = child
        automation.contentHash = "first"
        let old = automation.content
        automation.contentHash = "second"
        precondition(automation.content != old && automation.acceptsEdit(old))
        automation.version = "v2"
        precondition(!automation.acceptsEdit(old))
        var longName = child
        longName.name = String(repeating: "x", count: 200)
        longName.version = String(repeating: "a", count: 64)
        longName.contentHash = String(repeating: "b", count: 64)
        let metadata = longName.metadata
        precondition(metadata.count <= 128 && longName.content.count <= 128)
        longName.name += "y"
        precondition(longName.metadata != metadata)
        let anchor: NSFileProviderSyncAnchor
        do {
            let store = try CatalogStore(url: url)
            try store.replaceChildren(of: .root, with: [.drive])
            anchor = try store.anchor()
            try store.replaceChildren(of: .drive, with: [folder])
            try store.replaceChildren(of: folder, with: [child])
            let first = try store.changes(.workingSet, from: anchor)
            precondition(Set(first.0.map { $0.node.id }) == [folder.id, child.id])
            try store.replaceChildren(of: folder, with: [child])
            let unchanged = try store.anchor()
            precondition(unchanged == first.2)

            // A broken listing must roll back its deletions and journal.
            var invalid = try folder.child("invalid")
            invalid.parent = "nonexistent"
            do {
                try store.replaceChildren(of: folder, with: [invalid])
                fatalError("accepted an orphan")
            } catch { }
            let after = try store.items(ID(folder.id))
            let rolledBack = try store.anchor()
            precondition(after == [child] && rolledBack == unchanged)
        }

        let reopened = try CatalogStore(url: url)
        let loaded = try reopened.node(child.id)
        precondition(loaded == child)
        try reopened.replaceChildren(of: .drive, with: [])
        let removed = try reopened.changes(.workingSet, from: anchor)
        precondition(removed.0.isEmpty && Set(removed.1.map(\.rawValue)) == [folder.id, child.id])
        let local = try reopened.changes(ID(Node.drive.id), from: anchor)
        precondition(local.1 == [ID(folder.id)])
        let queue = try reopened.refreshQueue()
        precondition(!queue.contains(folder.id))
        let fresh = try CatalogStore(url: dir.appendingPathComponent("another.sqlite"))
        do {
            _ = try fresh.changes(.workingSet, from: anchor)
            fatalError("accepted a different catalog's anchor")
        } catch let error as NSError {
            precondition(error == failure(.syncAnchorExpired))
        }

        // A request can be older than the first sighting of the entry.
        let other = try Node.drive.child("other")
        var moved = try other.child(child.name)
        moved.id = child.id
        moved.version = "v2"
        try fresh.replaceChildren(of: .root, with: [.drive])
        try fresh.replaceChildren(of: .drive, with: [folder, other])
        let early = try fresh.requestStart()
        try fresh.replaceChildren(of: other, with: [moved])
        let stale = try fresh.replaceChildren(of: folder, with: [child], since: early)
        let observed = try fresh.node(child.id)
        precondition(!stale && observed == moved)

        // A fresh move is valid. Neither an old listing nor an upload
        // response from the previous folder may put the file back.
        let beforeMove = try fresh.requestStart()
        try fresh.replaceChildren(of: folder, with: [child])
        let oldListing = try fresh.replaceChildren(of: other, with: [moved], since: beforeMove)
        let oldSave = try fresh.save(moved, replacing: moved.id, in: other, since: beforeMove)
        let current = try fresh.node(child.id)
        precondition(!oldListing && !oldSave && current == child)
        let beforeDelete = try fresh.requestStart()
        try fresh.replaceChildren(of: folder, with: [])
        let deleted = try fresh.save(child, replacing: child.id, in: folder, since: beforeDelete)
        let missing = try fresh.node(child.id)
        precondition(!deleted && missing == nil)

        // A late removal reply must not hide a recreated LiveFS file.
        let gone = try fresh.reconciledSave(nil, replacing: child.id, refetch: false)
        precondition(gone.0 == nil && !gone.1)
        try fresh.replaceChildren(of: folder, with: [child])
        let deleting = try fresh.requestStart()
        try fresh.replaceChildren(of: folder, with: [])
        try fresh.replaceChildren(of: folder, with: [child])
        let appliedDelete = try fresh.save(nil, replacing: child.id, in: folder, since: deleting)
        let replacement = try fresh.reconciledSave(nil, replacing: child.id, refetch: false)
        precondition(!appliedDelete && replacement.0?.node == child && replacement.1)

        // A descendant refresh changes neither the folder nor its parent.
        // Removing the sibling is safe, but cascading through the refresh isn't.
        let nested = try folder.child("nested")
        var leaf = try nested.child("report.txt")
        leaf.version = "v1"
        try fresh.replaceChildren(of: folder, with: [nested])
        try fresh.replaceChildren(of: nested, with: [leaf])
        let listing = try fresh.requestStart()
        let start = try fresh.anchor()
        try fresh.replaceChildren(of: nested, with: [leaf])
        let unchanged = try fresh.anchor()
        let staleRemoval = try fresh.replaceChildren(of: .drive, with: [], since: listing)
        precondition(unchanged == start && !staleRemoval)
        leaf.version = "v2"
        try fresh.replaceChildren(of: nested, with: [leaf])
        let cascade = try fresh.replaceChildren(of: .drive, with: [], since: listing)
        let delta = try fresh.changes(.workingSet, from: start)
        precondition(!cascade && delta.1.isEmpty && delta.0.map(\.node) == [leaf])
        let sibling = try fresh.replaceChildren(of: .drive, with: [folder], since: listing)
        let survivor = try fresh.node(leaf.id)
        precondition(sibling && survivor == leaf)

        let beforeRemoval = try fresh.requestStart()
        try fresh.replaceChildren(of: nested, with: [])
        let delayed = try fresh.replaceChildren(of: .drive, with: [], since: beforeRemoval)
        precondition(!delayed)
        let retry = try fresh.requestStart()
        try fresh.rotate(nested.id)
        let applied = try fresh.replaceChildren(of: .drive, with: [], since: retry)
        precondition(applied)
        let pruned = try fresh.node(nested.id)
        precondition(pruned == nil)
        print("Catalog restart, rollback, revocation, anchors and delayed replies across moves and deletes passed")
    }
}
