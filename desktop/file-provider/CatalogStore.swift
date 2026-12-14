import FileProvider
import SQLite3

// Used only on the catalog actor. The journal and the metadata it describes
// commit together. No file content or credentials enter this database.
final class CatalogStore {
    private let db: OpaquePointer
    private let encoder = JSONEncoder()
    private let decoder = JSONDecoder()
    private var epoch = ""

    init(url: URL) throws {
        try FileManager.default.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
        var handle: OpaquePointer?
        guard sqlite3_open(url.path, &handle) == SQLITE_OK, let handle else {
            sqlite3_close(handle)
            throw failure(.cannotSynchronize)
        }
        db = handle
        encoder.outputFormatting = .sortedKeys
        sqlite3_busy_timeout(db, 3000)
        guard sqlite3_exec(db, """
            PRAGMA foreign_keys = ON;
            BEGIN IMMEDIATE;
            CREATE TABLE IF NOT EXISTS identity (epoch TEXT PRIMARY KEY);
            INSERT INTO identity SELECT hex(randomblob(16)) WHERE NOT EXISTS (SELECT 1 FROM identity);
            CREATE TABLE IF NOT EXISTS nodes (
                id TEXT PRIMARY KEY, parent TEXT REFERENCES nodes(id) ON DELETE CASCADE, data TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS by_parent ON nodes(parent);
            CREATE TABLE IF NOT EXISTS visits (
                turn INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE REFERENCES nodes(id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS validations (
                turn INTEGER PRIMARY KEY, id TEXT UNIQUE REFERENCES nodes(id) ON DELETE CASCADE
            );
            DROP TABLE IF EXISTS drive_scans;
            CREATE TABLE IF NOT EXISTS detached (
                id TEXT PRIMARY KEY, parent TEXT, data TEXT, visited INTEGER, turn INTEGER,
                space TEXT REFERENCES nodes(id) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS detached_parent ON detached(parent);
            CREATE INDEX IF NOT EXISTS detached_space ON detached(space);
            CREATE INDEX IF NOT EXISTS detached_turn ON detached(turn);
            CREATE TABLE IF NOT EXISTS journal (
                seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT, parent TEXT, document INTEGER
            );
            CREATE TRIGGER IF NOT EXISTS added AFTER INSERT ON nodes WHEN NEW.parent IS NOT NULL BEGIN
                INSERT INTO journal(id,parent) VALUES(NEW.id,NEW.parent);
            END;
            CREATE TRIGGER IF NOT EXISTS changed AFTER UPDATE ON nodes BEGIN
                INSERT INTO journal(id,parent) SELECT OLD.id,OLD.parent WHERE OLD.parent != NEW.parent;
                INSERT INTO journal(id,parent) VALUES(NEW.id,NEW.parent);
            END;
            """, nil, nil, nil) == SQLITE_OK else { throw failure(.cannotSynchronize) }
        // Older deletions lack the kind needed to replay a document subscription.
        if try query("SELECT name FROM pragma_table_info('journal') WHERE name='document'").isEmpty {
            try execute("ALTER TABLE journal ADD COLUMN document INTEGER")
            try execute("UPDATE identity SET epoch=hex(randomblob(16))")
            try execute("DROP TRIGGER IF EXISTS removed")
            try execute("DROP TRIGGER IF EXISTS detached_removed")
        }
        guard sqlite3_exec(db, """
            CREATE TRIGGER IF NOT EXISTS removed AFTER DELETE ON nodes BEGIN
                INSERT INTO journal(id,parent,document)
                VALUES(OLD.id,OLD.parent,json_extract(OLD.data,'$.version') IS NOT NULL);
            END;
            CREATE TRIGGER IF NOT EXISTS detached_removed AFTER DELETE ON detached
            WHEN NOT EXISTS (SELECT 1 FROM nodes WHERE id=OLD.id) BEGIN
                INSERT INTO journal(id,parent,document)
                VALUES(OLD.id,NULL,json_extract(OLD.data,'$.version') IS NOT NULL);
            END;
            COMMIT;
            """, nil, nil, nil) == SQLITE_OK else { throw failure(.cannotSynchronize) }
        epoch = try query("SELECT epoch FROM identity")[0]
        try execute("INSERT OR IGNORE INTO nodes(id,data) VALUES(?,?)", [Node.root.id, try encoded(.root)])
    }

    deinit { sqlite3_close(db) }

    // All parameters and single-column results are non-null text.
    private func query(_ sql: String, _ values: [String] = []) throws -> [String] {
        var statement: OpaquePointer?
        guard sqlite3_prepare_v2(db, sql, -1, &statement, nil) == SQLITE_OK else { throw failure(.cannotSynchronize) }
        defer { sqlite3_finalize(statement) }
        let copy = unsafeBitCast(-1, to: sqlite3_destructor_type.self)
        for (i, value) in values.enumerated() {
            guard sqlite3_bind_text(statement, Int32(i + 1), value, -1, copy) == SQLITE_OK
            else { throw failure(.cannotSynchronize) }
        }
        var rows: [String] = []
        while true {
            switch sqlite3_step(statement) {
            case SQLITE_ROW:
                guard let text = sqlite3_column_text(statement, 0) else { throw failure(.cannotSynchronize) }
                rows.append(String(cString: text))
            case SQLITE_DONE: return rows
            default: throw failure(.cannotSynchronize)
            }
        }
    }

    private func execute(_ sql: String, _ values: [String] = []) throws { _ = try query(sql, values) }

    private func transaction<T>(_ change: () throws -> T) throws -> T {
        try execute("BEGIN IMMEDIATE")
        do {
            let result = try change()
            try execute("COMMIT")
            return result
        } catch {
            try? execute("ROLLBACK")
            throw error
        }
    }

    private func encoded(_ node: Node) throws -> String {
        String(decoding: try encoder.encode(node), as: UTF8.self)
    }

    private func decode(_ text: String) throws -> Node {
        try decoder.decode(Node.self, from: Data(text.utf8))
    }

    func node(_ id: String) throws -> Node? {
        try query("SELECT data FROM nodes WHERE id=?", [id]).first.map(decode)
    }

    func isDetached(_ id: String) throws -> Bool {
        try !query("SELECT id FROM detached WHERE id=?", [id]).isEmpty
    }

    // A pending move has no safe path yet. Only a confirmed absence
    // should tell File Provider that the remote item is gone.
    func lookup(_ id: String) throws -> Node? {
        if let live = try node(id) { return live }
        if try isDetached(id) { throw failure(.serverUnreachable) }
        return nil
    }

    func requireNode(_ id: String) throws -> Node {
        guard let live = try lookup(id) else { throw failure(.noSuchItem) }
        return live
    }

    func items(_ id: ID) throws -> [Node] {
        if id == .workingSet { return try query("SELECT data FROM nodes WHERE parent IS NOT NULL ORDER BY id").map(decode) }
        return try query("SELECT data FROM nodes WHERE parent=? ORDER BY id", [id.rawValue]).map(decode)
    }

    struct FolderCycle: Error {}

    private func put(_ node: Node) throws {
        let driveFolder = node.entryID != nil && node.directory
        let previous = driveFolder ? try self.node(node.id) : nil
        if let previous, previous.parent != node.parent {
            // The server may already have moved a descendant out from under us.
            // Roll back before the caller refreshes the cached path.
            let cycle = try query("""
                WITH RECURSIVE ancestors(id) AS (
                    SELECT ? UNION SELECT n.parent FROM nodes n JOIN ancestors a ON n.id=a.id
                    WHERE n.parent IS NOT NULL
                )
                SELECT id FROM ancestors WHERE id=?
                """, [node.parent, node.id])
            guard cycle.isEmpty else { throw FolderCycle() }
        }
        try execute("""
            INSERT INTO nodes(id,parent,data) VALUES(?,?,?)
            ON CONFLICT(id) DO UPDATE SET parent=excluded.parent, data=excluded.data WHERE data!=excluded.data
            """, [node.id, node.parent, try encoded(node)])
        guard node.entryID != nil else { return }
        // Seeing an entry anywhere consumes its old location, so restoring
        // a folder can't bring back a child that has since moved away.
        let visited = try query("DELETE FROM detached WHERE id=? RETURNING visited", [node.id]).first
        guard driveFolder, previous?.path != node.path else { return }

        // Destination first: rebase the live children. Source first: only
        // the same stable folder ID can recover a detached listing.
        let children: [Node]
        if previous != nil {
            children = try items(ID(node.id))
        } else {
            guard let visited else { return }
            if visited == "1" { try rotate(node.id) }
            children = try query("SELECT data FROM detached WHERE parent=?", [node.id]).map(decode)
        }
        for var child in children {
            child.path = try node.child(child.name).path
            try put(child)
        }
    }

    // Keep the subtree until a listing restores it or Drive confirms removal.
    // The enclosing listing advances the visit counter after this snapshot.
    private func detach(_ entry: Node) throws {
        guard let space = entry.space, entry.entryID != nil else { return }
        try execute("""
            WITH RECURSIVE subtree(id) AS (
                SELECT ?1 UNION ALL SELECT n.id FROM nodes n JOIN subtree s ON n.parent=s.id
            )
            INSERT OR REPLACE INTO detached(id,parent,data,visited,turn,space)
            SELECT n.id, CASE WHEN n.id != ?1 THEN n.parent END, n.data, v.id IS NOT NULL,
                   (SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='visits'),0)), ?2
            FROM subtree s JOIN nodes n ON s.id=n.id LEFT JOIN visits v ON s.id=v.id
            """, [entry.id, "space-" + space])
    }

    // A listing of another folder can move an entry while this request
    // is in flight, even if we had never seen that entry here before.
    // Check the journal in the same transaction as the upserts.
    private func canApply(since start: Int64, to folder: Node, writing ids: Set<String>) throws -> Bool {
        guard try node(folder.id) == folder else { return false }
        if try sequence() == start { return true }
        guard try start >= journalFloor() else { return false }
        let changes = try query("SELECT CASE WHEN parent=? THEN parent ELSE id END FROM journal WHERE seq>?",
                                [folder.id, String(start)])
        return !changes.contains { $0 == folder.id || ids.contains($0) }
    }

    struct RequestStart {
        let sequence: Int64
        let turn: Int64
    }

    func requestStart() throws -> RequestStart {
        let marks = try query("""
            SELECT COALESCE(MAX(seq),0) FROM journal
            UNION ALL SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='visits'),0)
            """)
        guard let sequence = Int64(marks[0]), let turn = Int64(marks[1]) else { throw failure(.cannotSynchronize) }
        return RequestStart(sequence: sequence, turn: turn)
    }

    func replaceChildren(of folder: Node, with children: [Node], since start: RequestStart) throws -> Bool {
        try transaction {
            let ids = Set(children.map(\.id))
            guard try canApply(since: start.sequence, to: folder, writing: ids) else { return false }
            let before = try items(ID(folder.id))
            let removed = before.filter { !ids.contains($0.id) }
            let existing = Dictionary(uniqueKeysWithValues: before.map { ($0.id, $0) })
            if folder.space != nil, children.contains(where: { existing[$0.id] == nil }) {
                // An unchanged source listing still confirms a file's location.
                let confirmed = try query("""
                    SELECT n.id FROM validations v JOIN nodes n ON n.parent=v.id
                    WHERE v.turn>? AND v.id!=?
                    """, [String(start.turn), folder.id])
                guard ids.isDisjoint(with: confirmed) else { return false }
            }
            var subtrees = Set(removed.filter(\.directory).map(\.id))
            // An incoming Drive folder can also move a whole subtree. A
            // newer validation of its old location supersedes this listing.
            for child in children where child.directory && child.entryID != nil && existing[child.id]?.path != child.path {
                subtrees.insert(child.id)
            }
            if !subtrees.isEmpty {
                // A successful listing validates its folder even when no
                // metadata changed. Journaled parents cover old paths too.
                let affected = try query("""
                    WITH RECURSIVE ancestors(id) AS (
                        SELECT parent FROM journal WHERE seq > ? AND parent IS NOT NULL
                        UNION
                        SELECT id FROM validations WHERE turn > ?
                        UNION
                        SELECT n.parent FROM nodes n JOIN ancestors a ON n.id = a.id
                        WHERE n.parent IS NOT NULL
                    )
                    SELECT id FROM ancestors
                    """, [String(start.sequence), String(start.turn)])
                guard subtrees.isDisjoint(with: affected) else { return false }
            }
            for old in removed {
                try detach(old)
                try remove(old.id)
            }
            for child in children where existing[child.id] != child { try put(child) }
            try rotate(folder.id)
            // Failed refreshes also rotate the queue. Only successful ones
            // can invalidate a pending removal, without advancing the anchor.
            try execute("INSERT OR REPLACE INTO validations(turn,id) SELECT turn,id FROM visits WHERE id=?", [folder.id])
            // Older anchors force a fresh enumeration, never a partial delta.
            try execute("DELETE FROM journal WHERE seq <= (SELECT MAX(seq) FROM journal) - 20000")
            return true
        }
    }

    func save(_ updated: Node?, replacing id: String, in parent: Node, since start: RequestStart) throws -> Bool {
        try transaction {
            // A writer can restore the cached bytes before our reply arrives.
            // An unchanged listing still validates that newer head.
            guard try canApply(since: start.sequence, to: parent, writing: [updated?.id ?? id]),
                  try query("SELECT id FROM validations WHERE id=? AND turn>?", [parent.id, String(start.turn)]).isEmpty
            else { return false }
            if let updated { try put(updated) } else { try remove(id) }
            return true
        }
    }

    func reconciledSave(_ updated: Node?, replacing id: String, refetch: Bool) throws -> (Item?, Bool) {
        guard let current = try lookup(updated?.id ?? id) else {
            guard updated == nil else { throw failure(.noSuchItem) }
            return (nil, false)
        }
        // LiveFS reuses the path ID when a file is recreated during a delete.
        // Even identical replacement bytes must supersede the local delete edit.
        guard let updated else { return (current.item, true) }
        return (current.item, refetch || current.content != updated.content)
    }

    func remove(_ id: String) throws {
        try execute("DELETE FROM nodes WHERE id=? AND parent IS NOT NULL", [id])
    }

    // Check one bounded batch per refresh. Rotate it behind other spaces
    // even if this lookup fails. Visits order work, never prove deletion.
    func pendingMoves() throws -> [Node] {
        // Every detach precedes the visit that commits its listing. Keep
        // the queued turn below the next request's lower bound.
        try query("""
            UPDATE detached SET turn=(SELECT seq-1 FROM sqlite_sequence WHERE name='visits')
            WHERE id IN (
                SELECT id FROM detached
                WHERE space=(SELECT space FROM detached ORDER BY turn LIMIT 1)
                ORDER BY turn, parent IS NOT NULL LIMIT 64
            ) RETURNING data
            """).map(decode)
    }

    func confirmMissing(_ ids: [String], since start: RequestStart) throws {
        guard !ids.isEmpty else { return }
        try transaction {
            // A delayed answer cannot remove an entry restored and detached again.
            for id in ids {
                try execute("DELETE FROM detached WHERE id=? AND turn<?", [id, String(start.turn)])
            }
        }
    }

    func rotate(_ id: String) throws {
        try execute("INSERT OR REPLACE INTO visits(id) SELECT id FROM nodes WHERE id=?", [id])
    }

    func refreshQueue() throws -> [String] {
        let roots = [Node.drive.id, try Node.root.child("workspaces").id]
        let first = try query("SELECT id FROM visits WHERE id IN (?,?)", roots)
        return try first + query("SELECT id FROM visits WHERE id NOT IN (?,?) ORDER BY turn LIMIT 12", roots)
    }

    private func sequence() throws -> Int64 {
        guard let value = try query("SELECT COALESCE(MAX(seq),0) FROM journal").first.flatMap(Int64.init)
        else { throw failure(.cannotSynchronize) }
        return value
    }

    private func journalFloor() throws -> Int64 {
        guard let floor = try query("SELECT COALESCE(MIN(seq),1)-1 FROM journal").first.flatMap(Int64.init)
        else { throw failure(.cannotSynchronize) }
        return floor
    }

    func anchor() throws -> NSFileProviderSyncAnchor {
        try NSFileProviderSyncAnchor(Data("\(epoch):\(sequence())".utf8))
    }

    // A missing folder must never consume its children's changes as a document.
    // Keep its anchor until the folder moves or its removal is confirmed.
    private func isDocument(_ id: String) throws -> Bool {
        if let live = try node(id) { return !live.directory }
        if let pending = try query("SELECT data FROM detached WHERE id=?", [id]).first {
            guard try !decode(pending).directory else { throw failure(.serverUnreachable) }
            return true
        }
        let removed = try query("SELECT COALESCE(document,0) FROM journal WHERE id=? ORDER BY seq DESC LIMIT 1", [id])
        guard removed.first == "1" else { throw failure(.noSuchItem) }
        return true
    }

    func changes(_ id: ID, from anchor: NSFileProviderSyncAnchor,
                 wasDocument: Bool = false) throws -> ([Item], [ID], NSFileProviderSyncAnchor) {
        try transaction {
            let parts = String(decoding: anchor.rawValue, as: UTF8.self).split(separator: ":")
            guard parts.count == 2, parts[0] == epoch, let start = Int64(parts[1]), start >= 0,
                  start <= (try sequence()), start >= (try journalFloor()) else { throw failure(.syncAnchorExpired) }
            let global = id == .workingSet
            let document = try !global && (wasDocument || isDocument(id.rawValue))
            // The old parent sees a departure immediately. Other observers
            // wait for a move, confirmed removal or space revocation. The latter two
            // journal a fresh deletion even if the observer advanced its anchor.
            var filter = global ? "" : (document ? " AND id=?" : " AND parent=?")
            if global || document {
                filter += " AND NOT EXISTS (SELECT 1 FROM detached WHERE detached.id=journal.id)"
            }
            let args = global ? [String(start)] : [String(start), id.rawValue]
            let ids = try query("SELECT DISTINCT id FROM journal WHERE seq>?" + filter, args)
            var changed: [Item] = []
            var removed: [ID] = []
            for key in ids {
                if let current = try node(key), global || document || current.parent == id.rawValue {
                    changed.append(current.item)
                } else { removed.append(ID(key)) }
            }
            return (changed, removed, try self.anchor())
        }
    }
}
