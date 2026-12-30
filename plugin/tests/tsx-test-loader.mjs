// Node ESM loader hook for rendering plugin TSX components in unit tests without
// adding any npm dependencies beyond `typescript` (already in plugin/package.json).
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import ts from "typescript";

const REACT_TEST_HARNESS_URL = "virtual:catchup-react-harness";
const JSX_RUNTIME_URL = "virtual:catchup-jsx-runtime";
const REACT_NATIVE_URL = "virtual:catchup-react-native";
const PASEO_CLIENT_URL = "virtual:catchup-paseo-client";
const PASEO_CLIENT_UI_URL = "virtual:catchup-paseo-client-ui";
const REACT_QUERY_URL = "virtual:catchup-react-query";

const HARNESS_SOURCE = `
let currentHookStates = [];
let currentHookIndex = 0;
let pendingEffects = [];

export const Fragment = Symbol.for("catchup.test.fragment");

export function __beginRender(hookStates, onExternalUpdate) {
  currentHookStates = hookStates;
  currentHookIndex = 0;
  currentHookStates.__onExternalUpdate = onExternalUpdate;
}

export function __flushEffects() {
  const queue = pendingEffects;
  pendingEffects = [];
  for (const run of queue) run();
}

export function __cleanupAll(hookStore) {
  for (const states of hookStore.values()) {
    for (const entry of states) {
      if (entry && entry.__cleanup) {
        const cleanup = entry.__cleanup;
        entry.__cleanup = null;
        cleanup();
      }
    }
  }
}

function depsEqual(a, b) {
  return (
    Array.isArray(a) &&
    Array.isArray(b) &&
    a.length === b.length &&
    a.every((d, i) => Object.is(d, b[i]))
  );
}

export function useState(initial) {
  const idx = currentHookIndex++;
  if (!(idx in currentHookStates)) {
    currentHookStates[idx] = typeof initial === "function" ? initial() : initial;
  }
  const states = currentHookStates;
  const setState = (next) => {
    states[idx] = typeof next === "function" ? next(states[idx]) : next;
  };
  return [states[idx], setState];
}

export function useMemo(factory, deps) {
  const idx = currentHookIndex++;
  const prev = currentHookStates[idx];
  if (prev && depsEqual(deps, prev.deps)) return prev.value;
  const value = factory();
  currentHookStates[idx] = { deps, value };
  return value;
}

export function useRef(initial) {
  const idx = currentHookIndex++;
  if (!(idx in currentHookStates)) {
    currentHookStates[idx] = { current: initial };
  }
  return currentHookStates[idx];
}

export function useEffect(effect, deps) {
  const idx = currentHookIndex++;
  const states = currentHookStates;
  const prev = states[idx];
  const shouldRun = !prev || deps === undefined || !depsEqual(deps, prev.deps);
  if (shouldRun) {
    const slot = prev ?? { deps, __cleanup: null };
    slot.deps = deps;
    states[idx] = slot;
    pendingEffects.push(() => {
      if (slot.__cleanup) {
        slot.__cleanup();
        slot.__cleanup = null;
      }
      const cleanup = effect();
      if (typeof cleanup === "function") {
        slot.__cleanup = cleanup;
      }
    });
  }
}

export function useSyncExternalStore(subscribe, getSnapshot) {
  const idx = currentHookIndex++;
  const states = currentHookStates;
  const prev = states[idx];
  const onExternalUpdate = states.__onExternalUpdate;
  if (!prev || prev.subscribe !== subscribe) {
    if (prev?.__cleanup) {
      const cleanup = prev.__cleanup;
      prev.__cleanup = null;
      cleanup();
    }
    const unsub = subscribe(() => {
      if (typeof onExternalUpdate === "function") onExternalUpdate();
    });
    states[idx] = { subscribe, __cleanup: unsub };
  }
  return getSnapshot();
}

export function createElement(type, props, ...children) {
  const finalProps = { ...(props ?? {}) };
  if (children.length === 1) finalProps.children = children[0];
  else if (children.length > 1) finalProps.children = children;
  return { $$typeof: "test.element", type, props: finalProps };
}

export default {
  Fragment,
  createElement,
  useState,
  useMemo,
  useRef,
  useEffect,
  useSyncExternalStore,
  __beginRender,
  __flushEffects,
  __cleanupAll,
};
`;

const JSX_RUNTIME_SOURCE = `
import { Fragment } from "${REACT_TEST_HARNESS_URL}";
export { Fragment };
export function jsx(type, props, key) {
  return { $$typeof: "test.element", type, key: key ?? null, props: props ?? {} };
}
export const jsxs = jsx;
export const jsxDEV = jsx;
`;

const REACT_NATIVE_SOURCE = `
export const View = "View";
export const Text = "Text";
export const Pressable = "Pressable";
export const ScrollView = "ScrollView";
export const TextInput = "TextInput";
export const Platform = {
  OS: "ios",
  select(spec) {
    return spec?.ios ?? spec?.default;
  },
};
export const StyleSheet = {
  create(styles) {
    return styles;
  },
};
export default { View, Text, Pressable, ScrollView, TextInput, Platform, StyleSheet };
`;

const PASEO_CLIENT_SOURCE = `
const rpcHandlers = new Map();
const openedUrls = [];
export function __setRpcMock(name, fn) {
  if (fn === null || fn === undefined) rpcHandlers.delete(name);
  else rpcHandlers.set(name, fn);
}
export function __clearRpcMocks() {
  rpcHandlers.clear();
  openedUrls.length = 0;
}
export function __getOpenedUrls() {
  return [...openedUrls];
}
export function useRpc(contract) {
  const name = typeof contract === "string" ? contract : contract?.name;
  return async (input) => {
    const fn = rpcHandlers.get(name);
    if (!fn) throw new Error("Unmocked RPC: " + String(name));
    return fn(input);
  };
}
export function useAgents() {
  return [];
}
export const openExternalUrl = async (url) => {
  openedUrls.push(url);
};
export default { useRpc, useAgents, openExternalUrl, __setRpcMock, __clearRpcMocks, __getOpenedUrls };
`;

const PASEO_CLIENT_UI_SOURCE = `
export const TextInput = "TextInput";
export const Icon = "Icon";
export const ExternalLink = "ExternalLink";
export default { TextInput, Icon, ExternalLink };
`;

const REACT_QUERY_SOURCE = `
const queryResults = new Map();
const invalidations = [];
function keyStr(queryKey) {
  return JSON.stringify(queryKey);
}
export function __setQueryData(queryKey, result) {
  queryResults.set(keyStr(queryKey), result);
}
export function __clearQueryData() {
  queryResults.clear();
  invalidations.length = 0;
}
export function __getInvalidations() {
  return [...invalidations];
}
export function useQuery(opts) {
  const hit = queryResults.get(keyStr(opts.queryKey));
  if (hit) {
    return {
      data: hit.data,
      isLoading: false,
      isError: Boolean(hit.isError),
      error: hit.error ?? null,
      refetch: async () => hit,
    };
  }
  return {
    data: undefined,
    isLoading: false,
    isError: false,
    error: null,
    refetch: async () => ({ data: undefined }),
  };
}
export function useMutation(opts) {
  return {
    isPending: false,
    mutate: (input) => {
      Promise.resolve(opts.mutationFn(input))
        .then((res) => opts.onSuccess?.(res))
        .catch((err) => opts.onError?.(err));
    },
    mutateAsync: (input) => opts.mutationFn(input),
  };
}
export function useQueryClient() {
  return {
    invalidateQueries: async ({ queryKey }) => {
      invalidations.push(queryKey);
    },
    setQueryData: (queryKey, next) => {
      const k = keyStr(queryKey);
      const prev = queryResults.get(k)?.data;
      const value = typeof next === "function" ? next(prev) : next;
      queryResults.set(k, { data: value, isError: false });
    },
  };
}
export default {
  useQuery,
  useMutation,
  useQueryClient,
  __setQueryData,
  __clearQueryData,
  __getInvalidations,
};
`;

export async function resolve(specifier, context, next) {
  if (specifier === "react" || specifier === REACT_TEST_HARNESS_URL) {
    return { url: REACT_TEST_HARNESS_URL, shortCircuit: true };
  }
  if (specifier === "react/jsx-runtime" || specifier === "react/jsx-dev-runtime" || specifier === JSX_RUNTIME_URL) {
    return { url: JSX_RUNTIME_URL, shortCircuit: true };
  }
  if (specifier === "react-native" || specifier === REACT_NATIVE_URL) {
    return { url: REACT_NATIVE_URL, shortCircuit: true };
  }
  if (specifier === "@getpaseo/plugin/client" || specifier === PASEO_CLIENT_URL) {
    return { url: PASEO_CLIENT_URL, shortCircuit: true };
  }
  if (specifier === "@getpaseo/plugin/client/ui" || specifier === PASEO_CLIENT_UI_URL) {
    return { url: PASEO_CLIENT_UI_URL, shortCircuit: true };
  }
  if (specifier === "@tanstack/react-query" || specifier === REACT_QUERY_URL) {
    return { url: REACT_QUERY_URL, shortCircuit: true };
  }

  try {
    return await next(specifier, context);
  } catch (error) {
    if (
      error?.code !== "ERR_MODULE_NOT_FOUND" ||
      !/^\.\.?\//.test(specifier) ||
      /\.[cm]?[jt]sx?$/.test(specifier)
    ) {
      throw error;
    }
    try {
      return await next(specifier + ".ts", context);
    } catch {
      return await next(specifier + ".tsx", context);
    }
  }
}

export async function load(url, context, next) {
  if (url === REACT_TEST_HARNESS_URL) {
    return { format: "module", source: HARNESS_SOURCE, shortCircuit: true };
  }
  if (url === JSX_RUNTIME_URL) {
    return { format: "module", source: JSX_RUNTIME_SOURCE, shortCircuit: true };
  }
  if (url === REACT_NATIVE_URL) {
    return { format: "module", source: REACT_NATIVE_SOURCE, shortCircuit: true };
  }
  if (url === PASEO_CLIENT_URL) {
    return { format: "module", source: PASEO_CLIENT_SOURCE, shortCircuit: true };
  }
  if (url === PASEO_CLIENT_UI_URL) {
    return { format: "module", source: PASEO_CLIENT_UI_SOURCE, shortCircuit: true };
  }
  if (url === REACT_QUERY_URL) {
    return { format: "module", source: REACT_QUERY_SOURCE, shortCircuit: true };
  }

  if (url.startsWith("file://") && (url.endsWith(".tsx") || url.endsWith(".ts"))) {
    const filePath = fileURLToPath(url);
    const source = await readFile(filePath, "utf8");
    const transpiled = ts.transpileModule(source, {
      fileName: filePath,
      compilerOptions: {
        module: ts.ModuleKind.ESNext,
        target: ts.ScriptTarget.ES2022,
        jsx: ts.JsxEmit.ReactJSX,
        esModuleInterop: true,
        allowSyntheticDefaultImports: true,
        sourceMap: false,
      },
    });
    return {
      format: "module",
      source: transpiled.outputText,
      shortCircuit: true,
    };
  }

  return next(url, context);
}
