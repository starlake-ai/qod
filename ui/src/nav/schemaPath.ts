// The catalog names a schema by its path: `a.main` is `main` nested in `a`, `"a.main"` the
// top-level schema of that name (a segment holding a dot or a double quote is in double quotes,
// `"` doubled). The server owns the format: these only tell the kinds apart.

export const NESTED_SCHEMA_NOTE = 'Nested schemas can be browsed but not queried yet';

/** Whether a schema path has more than one segment: a dot outside double quotes. */
export function isNestedSchema(path: string): boolean {
  return path.replace(/"[^"]*"/g, '').includes('.');
}

/** The schemas a `table:<schema>.<table>` maintenance scope can name: plain top-level names. */
export function maintenanceSchemas(names: string[]): string[] {
  return names.filter(n => !/[."]/.test(n));
}
