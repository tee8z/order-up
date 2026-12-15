// A resolve hook for tests that import the plugin server's modules. They import each other
// as the bundler does, without the .ts extension, which Node's own resolution refuses.
export async function resolve(specifier, context, next) {
  try {
    return await next(specifier, context);
  } catch (error) {
    if (error?.code !== "ERR_MODULE_NOT_FOUND" || !/^\.\.?\//.test(specifier) || /\.[cm]?[jt]sx?$/.test(specifier)) {
      throw error;
    }
    return next(specifier + ".ts", context);
  }
}
