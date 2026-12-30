const PENDING = '[data-diagram-pending]';

/** Resolves once every MermaidDiagram under `root` has its picture, or has
 *  given up on one and keeps its source. A copy taken sooner holds the source. */
export function diagramsDrawn(root: HTMLElement): Promise<void> {
  return new Promise((resolve) => {
    if (!root.querySelector(PENDING)) return resolve();
    const observer = new MutationObserver(() => {
      if (root.querySelector(PENDING)) return;
      observer.disconnect();
      resolve();
    });
    observer.observe(root, { subtree: true, childList: true, attributes: true });
  });
}
