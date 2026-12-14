// Polyfill for Node.js globals in browser — must run BEFORE any modules load.
(() => {
  window.global = window.globalThis || window;
  window.process = window.process || {
    env: {},
    browser: true,
    version: "",
    versions: {},
    nextTick: (fn) => {
      setTimeout(fn, 0);
    },
  };
  if (typeof window.require === "undefined") {
    window.require = (module) => {
      console.warn("require() called for:", module, "- this is not supported in browser");
      return {};
    };
    window.require.resolve = () => "";
  }
})();
