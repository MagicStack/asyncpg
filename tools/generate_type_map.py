#!/usr/bin/env python3
#
# Copyright (C) 2016-present the asyncpg authors and contributors
# <see AUTHORS file>
#
# This module is part of asyncpg and is released under
# the Apache 2.0 License: http://www.apache.org/licenses/LICENSE-2.0


import argparse
import asyncio

import asyncpg


# Array types with builtin codecs, necessary for codec
# bootstrap to work
#
_BUILTIN_ARRAYS = ('_text', '_oid')

_INVALIDOID = 0

# postgresql/src/include/access/transam.h: FirstBootstrapObjectId
_MAXBUILTINOID = 10000 - 1

# Types removed from newer PostgreSQL versions that we still support.
_LEGACY_TYPES = {
    210: 'smgr',
    702: 'abstime',
    703: 'reltime',
    704: 'tinterval',
    2282: 'opaque',
}

# A list of alternative names for builtin types.
_TYPE_ALIASES = {
    'smallint': 'int2',
    'int': 'int4',
    'integer': 'int4',
    'bigint': 'int8',
    'decimal': 'numeric',
    'real': 'float4',
    'double precision': 'float8',
    'timestamp with timezone': 'timestamptz',
    'timestamp without timezone': 'timestamp',
    'time with timezone': 'timetz',
    'time without timezone': 'time',
    'char': 'bpchar',
    'character': 'bpchar',
    'character varying': 'varchar',
    'bit varying': 'varbit'
}


async def runner(args):
    conn = await asyncpg.connect(host=args.pghost, port=args.pgport,
                                 user=args.pguser)

    buf = (
        '# Copyright (C) 2016-present the asyncpg authors and contributors\n'
        '# <see AUTHORS file>\n'
        '#\n'
        '# This module is part of asyncpg and is released under\n'
        '# the Apache 2.0 License: http://www.apache.org/licenses/LICENSE-2.0'
        '\n\n\n'
        '# GENERATED FROM pg_catalog.pg_type\n' +
        '# DO NOT MODIFY, use tools/generate_type_map.py to update\n\n' +
        'DEF INVALIDOID = {}\n'.format(_INVALIDOID) +
        'DEF MAXBUILTINOID = {}\n'.format(_MAXBUILTINOID)
    )

    pg_types = await conn.fetch('''
        SELECT
            oid,
            typname
        FROM
            pg_catalog.pg_type
        WHERE
            typtype IN ('b', 'p')
            AND (typelem = 0 OR typname = any($1) OR typlen > 0)
            AND oid <= $2
        ORDER BY
            oid
    ''', _BUILTIN_ARRAYS, _MAXBUILTINOID)

    defs = []
    defnames = {}
    typemap = {}
    array_types = []

    pg_types = _LEGACY_TYPES | {
        pg_type['oid']: pg_type['typname'] for pg_type in pg_types
    }

    for typeoid, typename in sorted(pg_types.items()):

        defname = '{}OID'.format(typename.upper())
        defnames[typeoid] = defname
        defs.append('DEF {name} = {oid}'.format(name=defname, oid=typeoid))

        if typename in _BUILTIN_ARRAYS:
            array_types.append(defname)
            typename = typename[1:] + '[]'

        typemap[defname] = typename

    buf += 'DEF MAXSUPPORTEDOID = {}\n\n'.format(max(pg_types))

    buf += '\n'.join(defs)

    buf += '\n\nARRAY_TYPES = {{{}}}'.format(', '.join(array_types))

    f_typemap = ('{}: {!r}'.format(dn, n) for dn, n in sorted(typemap.items()))
    buf += '\n\nBUILTIN_TYPE_OID_MAP = {{\n    {}\n}}'.format(
        ',\n    '.join(f_typemap))
    buf += ('\n\nBUILTIN_TYPE_NAME_MAP = ' +
            '{v: k for k, v in BUILTIN_TYPE_OID_MAP.items()}')

    for k, v in _TYPE_ALIASES.items():
        buf += ('\n\nBUILTIN_TYPE_NAME_MAP[{!r}] = \\\n    '
                'BUILTIN_TYPE_NAME_MAP[{!r}]'.format(k, v))

    # Joining on typarray rather than reading typelem leaves out the
    # fixed-length types that have a typelem but are not arrays
    # (name, point, int2vector, oidvector, ...).
    pg_arrays = await conn.fetch('''
        SELECT
            a.oid AS arrayoid,
            e.oid AS elemoid,
            e.typdelim AS elemdelim
        FROM
            pg_catalog.pg_type AS e
            INNER JOIN pg_catalog.pg_type AS a ON a.oid = e.typarray
        WHERE
            e.oid = any($1::oid[])
        ORDER BY
            a.oid
    ''', list(pg_types))

    f_arrays = (
        '{}: ({}, {!r})'.format(
            r['arrayoid'],
            defnames[r['elemoid']],
            r['elemdelim'].decode())
        for r in pg_arrays
    )
    buf += (
        '\n\n# Arrays of builtin types, which need no introspection:\n'
        '# array OID -> (element OID, element delimiter).\n'
        'BUILTIN_ARRAY_ELEMENT_TYPES = {{\n    {}\n}}'.format(
            ',\n    '.join(f_arrays)))

    print(buf)


def main():
    parser = argparse.ArgumentParser(
        description='generate protocol/pgtypes.pxi from pg_catalog.pg_types')
    parser.add_argument(
        '--pghost', type=str, default='127.0.0.1',
        help='PostgreSQL server host')
    parser.add_argument(
        '--pgport', type=int, default=5432,
        help='PostgreSQL server port')
    parser.add_argument(
        '--pguser', type=str, default='postgres',
        help='PostgreSQL server user')

    args = parser.parse_args()
    asyncio.run(runner(args))


if __name__ == '__main__':
    main()
