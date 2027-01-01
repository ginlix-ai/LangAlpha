declare module 'pagedjs' {
  interface FlowResult {
    total: number;
    performance: number;
    size: { width: { value: number; unit: string }; height: { value: number; unit: string } };
    pages: unknown[];
  }

  export class Previewer {
    constructor(options?: Record<string, unknown>);
    preview(
      content: DocumentFragment | Node,
      stylesheets: Array<string | Record<string, string>>,
      renderTo: HTMLElement,
    ): Promise<FlowResult>;
  }
}
