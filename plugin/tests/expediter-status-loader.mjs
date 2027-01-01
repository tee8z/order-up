// Only the status card needs the lightweight hook stand-ins in this test process.
export async function resolve(specifier, context, next) {
  if (specifier === "virtual:expediter-query" ||
      (specifier === "@tanstack/react-query" && context.parentURL?.endsWith("/expediter-status.tsx"))) {
    return { url: "virtual:expediter-query", shortCircuit: true };
  }
  return next(specifier, context);
}

export async function load(url, context, next) {
  if (url === "virtual:expediter-query") {
    return { format: "module", shortCircuit: true, source: `
      export let result = {};
      export let options;
      export function setResult(value) { result = value; }
      export function useQuery(input) { options = input; return result; }
    ` };
  }
  const loaded = await next(url, context);
  if (url !== "virtual:catchup-paseo-client") return loaded;
  return { ...loaded, source: loaded.source + `
    let agent;
    export function setAgent(value) { agent = value; }
    export function useAgent(id) { return agent?.id === id ? agent : null; }
  ` };
}
