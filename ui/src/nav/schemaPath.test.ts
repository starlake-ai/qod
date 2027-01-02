import { describe, expect, it } from 'vitest';
import { catalogTablePath } from './links';
import { isNestedSchema, maintenanceSchemas } from './schemaPath';

describe('schema paths', () => {
  it('tells a nested schema from a flat one whose name holds a dot', () => {
    expect(isNestedSchema('a.main')).toBe(true);
    expect(isNestedSchema('x."y.z"')).toBe(true);
    expect(isNestedSchema('"a""b".main')).toBe(true);
    for (const flat of ['main', '"a.main"', '"a"".b"', '']) expect(isNestedSchema(flat)).toBe(false);
  });
  it('offers a table maintenance run only the schemas its scope can name', () => {
    expect(maintenanceSchemas(['main', 'a.main', '"a.main"', 'tpch1'])).toEqual(['main', 'tpch1']);
  });
  it('survives the trip through a link', () => {
    const path = catalogTablePath('acme', 'lake', '"a.main"', 't');
    expect(path).toBe('/t/acme/catalog/lake/%22a.main%22/t');
    expect(decodeURIComponent(path.split('/')[5])).toBe('"a.main"');
  });
});
