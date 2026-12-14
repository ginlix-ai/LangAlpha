import FileProvider
import UniformTypeIdentifiers

private final class Enumeration: NSObject, NSFileProviderEnumerator {
    let id: ID
    let catalog: Catalog
    init(_ id: ID, _ catalog: Catalog) { self.id = id; self.catalog = catalog }
    func invalidate() {}

    func enumerateItems(for observer: NSFileProviderEnumerationObserver, startingAt page: NSFileProviderPage) {
        Task {
            do {
                let nodes = try await catalog.list(id)
                observer.didEnumerate(nodes.map(\.item))
                observer.finishEnumerating(upTo: nil)
            } catch { observer.finishEnumeratingWithError(error) }
        }
    }

    func currentSyncAnchor(completionHandler: @escaping (NSFileProviderSyncAnchor?) -> Void) {
        Task { completionHandler(try? await catalog.anchor()) }
    }

    func enumerateChanges(for observer: NSFileProviderChangeObserver, from old: NSFileProviderSyncAnchor) {
        Task {
            do {
                let (changed, removed, anchor) = try await catalog.changes(id, from: old)
                if !removed.isEmpty { observer.didDeleteItems(withIdentifiers: removed) }
                if !changed.isEmpty { observer.didUpdate(changed) }
                observer.finishEnumeratingChanges(upTo: anchor, moreComing: false)
            } catch { observer.finishEnumeratingWithError(error) }
        }
    }
}

private func work(_ run: @escaping () async -> Void) -> Progress {
    let progress = Progress(totalUnitCount: 1)
    let task = Task {
        await run()
        progress.completedUnitCount = 1
    }
    progress.cancellationHandler = { task.cancel() }
    return progress
}

// Progress delivers its cancellation handler asynchronously. Serialize
// cancel() itself with the callback so cancellation can't return between
// the last check and handoff. The callback may cancel its own progress.
private final class FetchProgress: Progress, @unchecked Sendable {
    typealias Completion = (URL?, NSFileProviderItem?, Error?) -> Void
    private let delivery = NSRecursiveLock()
    private var completion: Completion?

    init(_ done: @escaping Completion) {
        completion = done
        super.init(parent: nil, userInfo: nil)
        totalUnitCount = 1
    }

    override func cancel() {
        delivery.withLock { super.cancel() }
    }

    func finish(_ url: URL?, _ item: Item?, _ error: Error?) {
        delivery.withLock {
            let done = completion
            completion = nil
            if isCancelled {
                if let url { try? FileManager.default.removeItem(at: url) }
                done?(nil, nil, CocoaError(.userCancelled))
            } else {
                done?(url, item, error)
            }
        }
    }
}

func fetchFile(_ download: @escaping () async throws -> (URL, Item),
               completionHandler done: @escaping (URL?, NSFileProviderItem?, Error?) -> Void) -> Progress {
    let progress = FetchProgress(done)
    let task = Task {
        defer { progress.completedUnitCount = 1 }
        do {
            let (url, item) = try await download()
            progress.finish(url, item, nil)
        } catch { progress.finish(nil, nil, error) }
    }
    progress.cancellationHandler = { [weak progress] in
        task.cancel()
        progress?.finish(nil, nil, CocoaError(.userCancelled))
    }
    return progress
}

final class Provider: NSObject, NSFileProviderReplicatedExtension {
    let manager: NSFileProviderManager?
    let catalog: Catalog
    required init(domain: NSFileProviderDomain) {
        manager = NSFileProviderManager(for: domain)
        catalog = Catalog(domain: domain)
    }
    func invalidate() {}
    func enumerator(for id: ID, request: NSFileProviderRequest) throws -> NSFileProviderEnumerator {
        guard id != .trashContainer else { throw CocoaError(.featureUnsupported) }
        return Enumeration(id, catalog)
    }

    func item(for id: ID, request: NSFileProviderRequest,
              completionHandler done: @escaping (NSFileProviderItem?, Error?) -> Void) -> Progress {
        work { [catalog] in
            do { done(try await catalog.node(id.rawValue).item, nil) }
            catch { done(nil, error) }
        }
    }

    func fetchContents(for id: ID, version: NSFileProviderItemVersion?, request: NSFileProviderRequest,
                       completionHandler done: @escaping (URL?, NSFileProviderItem?, Error?) -> Void) -> Progress {
        fetchFile({ [catalog, manager] in
            guard let manager else { throw failure(.noSuchItem) }
            let url = try manager.temporaryDirectoryURL().appendingPathComponent(UUID().uuidString)
            let node = try await catalog.download(id.rawValue, version: version?.contentVersion, to: url)
            return (url, node.item)
        }, completionHandler: done)
    }

    func modifyItem(_ item: NSFileProviderItem, baseVersion: NSFileProviderItemVersion,
                    changedFields fields: NSFileProviderItemFields, contents url: URL?,
                    options: NSFileProviderModifyItemOptions, request: NSFileProviderRequest,
                    completionHandler done: @escaping (NSFileProviderItem?, NSFileProviderItemFields, Bool, Error?) -> Void) -> Progress {
        work { [catalog] in
            do {
                let node = try await catalog.node(item.itemIdentifier.rawValue)
                let moved = node.name != item.filename || node.parent != item.parentItemIdentifier.rawValue
                guard node.writable, !moved || (node.entryID != nil && fields == [.contents]) else { throw denied }
                guard fields.contains(.contents) else { done(node.item, [], false, nil); return }
                guard let url, !node.directory else {
                    throw failure(.cannotSynchronize)
                }
                // Finder can retry a committed upload with the old parent.
                // A nil base only permits confirmation of the same ID and bytes.
                let base = moved ? nil : baseVersion.contentVersion
                let (saved, refetch) = try await catalog.save(node, from: url, base: base, creating: false)
                await catalog.record(item.itemIdentifier, failed: false)
                done(saved, [], refetch, nil)
            } catch {
                if fields.contains(.contents) && !item.filename.hasPrefix(".") {
                    await catalog.record(item.itemIdentifier, failed: true)
                }
                done(nil, fields, false, error)
            }
        }
    }

    func createItem(basedOn template: NSFileProviderItem, fields: NSFileProviderItemFields, contents url: URL?,
                    options: NSFileProviderCreateItemOptions, request: NSFileProviderRequest,
                    completionHandler done: @escaping (NSFileProviderItem?, NSFileProviderItemFields, Bool, Error?) -> Void) -> Progress {
        work { [catalog] in
            do {
                let folder = try await catalog.node(template.parentItemIdentifier.rawValue)
                guard folder.writable, !template.filename.hasPrefix("."),
                      (url != nil || template.contentType == .folder) else { throw denied }
                let node = try folder.child(template.filename, document: folder.space == nil && url != nil)
                let (saved, refetch) = try await catalog.save(node, from: url, creating: true)
                await catalog.record(template.itemIdentifier, failed: false)
                done(saved, [], refetch, nil)
            } catch {
                if fields.contains(.contents) && !template.filename.hasPrefix(".") {
                    await catalog.record(template.itemIdentifier, failed: true)
                }
                done(nil, fields, false, error)
            }
        }
    }

    func deleteItem(identifier: ID, baseVersion: NSFileProviderItemVersion,
                    options: NSFileProviderDeleteItemOptions, request: NSFileProviderRequest,
                    completionHandler done: @escaping (Error?) -> Void) -> Progress {
        done(denied)
        return Progress()
    }
}
