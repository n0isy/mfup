import { createElement, StrictMode, useEffect } from "react";
import { createRoot } from "react-dom/client";
import { useMfupUpload } from "../../packages/react/src/index.js";

export async function runReact(target: string) {
  const mount = document.createElement("div");
  document.body.append(mount);
  const root = createRoot(mount);
  let api: ReturnType<typeof useMfupUpload>;
  let ready!: () => void, published!: () => void;
  const mounted = new Promise<void>((resolve) => {
    ready = resolve;
  });
  const rendered = new Promise<void>((resolve) => {
    published = resolve;
  });
  let sessions = 0;
  const transport: typeof fetch = async (input, init) => {
    if (String(input).endsWith("/mfup/sessions") && init?.method === "POST")
      sessions++;
    return fetch(input, init);
  };
  function Component() {
    api = useMfupUpload({ targetDir: target, fetch: transport });
    useEffect(() => ready(), []);
    const state = api.snapshot?.state;
    useEffect(() => {
      if (state === "published") published();
    }, [state]);
    return createElement("output", null, api.snapshot?.state ?? "idle");
  }
  root.render(createElement(StrictMode, null, createElement(Component)));
  try {
    await mounted;
    await api!.start([new File(["react"], "react.txt", { lastModified: 1 })]);
    let limit: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([
      rendered,
      new Promise<never>((_, reject) => {
        limit = setTimeout(
          () => reject(new Error("React did not render the published state")),
          15000,
        );
      }),
    ]).finally(() => clearTimeout(limit));
    return {
      sessions,
      state: api!.snapshot?.state,
      bytes: api!.snapshot?.confirmedBytes,
    };
  } finally {
    root.unmount();
    mount.remove();
  }
}
