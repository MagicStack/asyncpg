# Copyright (C) 2016-present the asyncpg authors and contributors
# <see AUTHORS file>
#
# This module is part of asyncpg and is released under
# the Apache 2.0 License: http://www.apache.org/licenses/LICENSE-2.0


import asyncio
import contextlib
import datetime
import decimal
import json
import uuid

from asyncpg import _testbase as tb
from asyncpg import connection as apg_con


MAX_RUNTIME = 0.25


class CountingIntrospectionConnection(apg_con.Connection):
    """Connection class recording which types it introspects."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.introspected = []

    async def _introspect_types(self, typeoids, timeout):
        self.introspected.append(sorted(typeoids))
        return await super()._introspect_types(typeoids, timeout)


class SlowIntrospectionConnection(CountingIntrospectionConnection):
    """Connection class to test introspection races."""

    async def _introspect_types(self, typeoids, timeout):
        await asyncio.sleep(0.4)
        return await super()._introspect_types(typeoids, timeout)


class TestIntrospection(tb.ConnectedTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.adminconn = cls.loop.run_until_complete(cls.connect())
        cls.loop.run_until_complete(
            cls.adminconn.execute('CREATE DATABASE asyncpg_intro_test'))

    @classmethod
    def tearDownClass(cls):
        cls.loop.run_until_complete(
            cls.adminconn.execute('DROP DATABASE asyncpg_intro_test'))

        cls.loop.run_until_complete(cls.adminconn.close())
        cls.adminconn = None

        super().tearDownClass()

    @classmethod
    def get_server_settings(cls):
        settings = super().get_server_settings()
        settings.pop('jit', None)
        return settings

    def setUp(self):
        super().setUp()
        self.loop.run_until_complete(self._add_custom_codec(self.con))

    async def _add_custom_codec(self, conn):
        # mess up with the codec - builtin introspection shouldn't be affected
        await conn.set_type_codec(
            "oid",
            schema="pg_catalog",
            encoder=lambda value: None,
            decoder=lambda value: None,
            format="text",
        )

    async def _fetch_introspected_type(self, extra_columns=''):
        # A domain has a server-assigned OID, so it is always introspected.
        await self.con.execute('CREATE DOMAIN intro_stmt_t AS int')
        try:
            await self.con.fetchval(
                'SELECT $1::intro_stmt_t' + extra_columns, 1)
        finally:
            await self.con.execute('DROP DOMAIN intro_stmt_t')

    @tb.with_connection_options(database='asyncpg_intro_test')
    async def test_introspection_on_large_db(self):
        await self.con.execute(
            'CREATE TABLE base ({})'.format(
                ','.join('c{:02} varchar'.format(n) for n in range(50))
            )
        )
        for n in range(1000):
            await self.con.execute(
                'CREATE TABLE child_{:04} () inherits (base)'.format(n)
            )

        await self.con.execute('CREATE DOMAIN intro_large_t AS int')

        with self.assertRunUnder(MAX_RUNTIME):
            await self.con.fetchval('SELECT $1::intro_large_t[]', [1, 2])

    @tb.with_connection_options(statement_cache_size=0)
    async def test_introspection_no_stmt_cache_01(self):
        old_uid = apg_con._uid

        self.assertEqual(self.con._stmt_cache.get_max_size(), 0)
        await self._fetch_introspected_type()

        await self.con.execute('''
            CREATE EXTENSION IF NOT EXISTS hstore
        ''')

        try:
            await self.con.set_builtin_type_codec(
                'hstore', codec_name='pg_contrib.hstore')
        finally:
            await self.con.execute('''
                DROP EXTENSION hstore
            ''')

        self.assertEqual(apg_con._uid, old_uid)

    @tb.with_connection_options(max_cacheable_statement_size=1)
    async def test_introspection_no_stmt_cache_02(self):
        # max_cacheable_statement_size will disable caching both for
        # the user query and for the introspection query.
        old_uid = apg_con._uid

        await self._fetch_introspected_type()

        await self.con.execute('''
            CREATE EXTENSION IF NOT EXISTS hstore
        ''')

        try:
            await self.con.set_builtin_type_codec(
                'hstore', codec_name='pg_contrib.hstore')
        finally:
            await self.con.execute('''
                DROP EXTENSION hstore
            ''')

        self.assertEqual(apg_con._uid, old_uid)

    @tb.with_connection_options(max_cacheable_statement_size=10000)
    async def test_introspection_no_stmt_cache_03(self):
        # max_cacheable_statement_size will disable caching for
        # the user query but not for the introspection query.
        old_uid = apg_con._uid

        await self._fetch_introspected_type(", '{}'".format('a' * 10000))

        self.assertGreater(apg_con._uid, old_uid)

    @contextlib.asynccontextmanager
    async def _counting_connection(self):
        conn = await self.connect(
            connection_class=CountingIntrospectionConnection)
        try:
            yield conn
        finally:
            await conn.close()

    async def test_builtin_arrays_are_not_introspected(self):
        cases = [
            ('bool[]', [True, None, False]),
            ('int2[]', [1, 2]),
            ('int4[]', [[1, 2], [3, 4]]),
            ('int8[]', [1, 3]),
            ('float8[]', [1.5]),
            ('numeric[]', [decimal.Decimal('1.10')]),
            ('varchar[]', ['APT29', None]),
            ('bpchar[]', ['a']),
            ('uuid[]', [uuid.UUID(int=1)]),
            ('date[]', [datetime.date(2026, 12, 17)]),
            ('timestamptz[]',
             [datetime.datetime(2026, 12, 17, tzinfo=datetime.timezone.utc)]),
            ('jsonb[]', ['{"a": 1}']),
            ('int8[]', []),
        ]

        async with self._counting_connection() as conn:
            for typename, value in cases:
                with self.subTest(type=typename, value=value):
                    self.assertEqual(
                        await conn.fetchval(f'SELECT $1::{typename}', value),
                        value)

            self.assertEqual(
                await conn.fetchval("SELECT ARRAY['x']::varchar[]"), ['x'])

            stmt = await conn.prepare('SELECT $1::int8[]')
            self.assertEqual(
                [(t.name, t.kind, t.schema) for t in stmt.get_parameters()],
                [('int8[]', 'array', 'pg_catalog')])
            self.assertEqual(
                [(a.type.name, a.type.kind, a.type.schema)
                 for a in stmt.get_attributes()],
                [('int8[]', 'array', 'pg_catalog')])

            self.assertEqual(conn.introspected, [])

    async def test_builtin_array_in_anonymous_record(self):
        # Anonymous record elements are resolved at decode time, not when
        # the statement is prepared, so introspection never sees them.  The
        # connection must be fresh: nothing may have loaded int8[] yet.
        async with self._counting_connection() as conn:
            self.assertEqual(
                await conn.fetchval(
                    "SELECT ROW(ARRAY[1, 2]::int8[], 'x'::text)"),
                ([1, 2], 'x'))

    async def test_builtin_array_follows_custom_element_codec(self):
        jsonb_codecs = {
            'text': dict(encoder=json.dumps, decoder=json.loads),
            # The form SQLAlchemy's asyncpg dialect installs.
            'binary': dict(
                encoder=lambda v: b'\x01' + json.dumps(v).encode(),
                decoder=lambda v: json.loads(v[1:].decode())),
        }
        query = 'SELECT $1::jsonb[]'
        for format, codec in jsonb_codecs.items():
            with self.subTest(format=format):
                async with self._counting_connection() as conn:
                    await conn.set_type_codec(
                        'jsonb', schema='pg_catalog', format=format, **codec)
                    self.assertEqual(
                        await conn.fetchval(query, [{'a': 1}]), [{'a': 1}])

                    # Drops the derived codecs, which must be rebuilt from
                    # the custom element codec without a catalog query.
                    await conn.reload_schema_state()
                    self.assertEqual(
                        await conn.fetchval(query, [{'b': 2}]), [{'b': 2}])

                    await conn.reset_type_codec('jsonb', schema='pg_catalog')
                    self.assertEqual(
                        await conn.fetchval(query, ['{"c": 3}']), ['{"c": 3}'])

                    self.assertEqual(conn.introspected, [])

    async def test_builtin_array_text_format_uses_element_delimiter(self):
        # box is the one builtin type whose array delimiter is ';' and not
        # ',', and a box value contains commas of its own.
        async with self._counting_connection() as conn:
            await conn.set_type_codec(
                'box', schema='pg_catalog', format='text',
                encoder=str, decoder=str)

            boxes = ['(1,1),(0,0)', '(2,2),(1,1)']
            self.assertEqual(
                await conn.fetchval(
                    "SELECT ARRAY[box '(1,1),(0,0)', box '(2,2),(1,1)']"),
                boxes)
            self.assertEqual(
                await conn.fetchval('SELECT $1::box[]', boxes), boxes)

            # A text-format array codec is derived once, not on each lookup.
            settings = conn._protocol.get_settings()
            box_array_oid = 1020
            self.assertIs(
                settings.get_data_codec(box_array_oid),
                settings.get_data_codec(box_array_oid))

            self.assertEqual(conn.introspected, [])

    async def test_arrays_of_user_types_are_still_introspected(self):
        await self.con.execute('CREATE DOMAIN intro_arr_t AS int')
        try:
            async with self._counting_connection() as conn:
                typeoid = await conn.fetchval(
                    "SELECT 'intro_arr_t[]'::regtype::oid")
                self.assertEqual(
                    await conn.fetchval('SELECT $1::intro_arr_t[]', [1, 2]),
                    [1, 2])
                self.assertEqual(len(conn.introspected), 1)
                self.assertIn(typeoid, conn.introspected[0])
        finally:
            await self.con.execute('DROP DOMAIN intro_arr_t')

    async def test_introspection_sticks_for_ps(self):
        # Test that the introspected codec pipeline for a prepared
        # statement is not affected by a subsequent codec cache bust.

        ps = await self.con._prepare('SELECT $1::json[]', use_cache=True)

        try:
            # Setting a custom codec blows the codec cache for derived types.
            await self.con.set_type_codec(
                'json', encoder=lambda v: v, decoder=json.loads,
                schema='pg_catalog', format='text'
            )

            # The originally prepared statement should still be OK and
            # use the previously selected codec.
            self.assertEqual(await ps.fetchval(['{"foo": 1}']), ['{"foo": 1}'])

            # The new query uses the custom codec.
            v = await self.con.fetchval('SELECT $1::json[]', ['{"foo": 1}'])
            self.assertEqual(v, [{'foo': 1}])

        finally:
            await self.con.reset_type_codec(
                'json', schema='pg_catalog')

    async def test_introspection_retries_after_cache_bust(self):
        # Test that codec cache bust racing with the introspection
        # query would cause introspection to retry.
        slow_intro_conn = await self.connect(
            connection_class=SlowIntrospectionConnection)
        await self._add_custom_codec(slow_intro_conn)
        try:
            await self.con.execute('''
                CREATE DOMAIN intro_1_t AS int;
                CREATE DOMAIN intro_2_t AS int;
            ''')

            await slow_intro_conn.fetchval('''
                SELECT $1::intro_1_t
            ''', 10)
            # slow_intro_conn cache is now populated with intro_1_t

            async def wait_and_drop():
                await asyncio.sleep(0.1)
                await slow_intro_conn.reload_schema_state()

            # Now, in parallel, run another query that
            # references both intro_1_t and intro_2_t.
            await asyncio.gather(
                slow_intro_conn.fetchval('''
                    SELECT $1::intro_1_t, $2::intro_2_t
                ''', 10, 20),
                wait_and_drop()
            )

            # Initial query + two tries for the second query.
            self.assertEqual(len(slow_intro_conn.introspected), 3)

        finally:
            await self.con.execute('''
                DROP DOMAIN intro_1_t;
                DROP DOMAIN intro_2_t;
            ''')
            await slow_intro_conn.close()

    @tb.with_connection_options(database='asyncpg_intro_test')
    async def test_introspection_loads_basetypes_of_domains(self):
        # Test that basetypes of domains are loaded to the
        # client encode/decode cache
        await self.con.execute('''
            DROP TABLE IF EXISTS test;
            DROP DOMAIN IF EXISTS num_array;
            CREATE DOMAIN num_array numeric[];
            CREATE TABLE test (
                num num_array
            );
        ''')

        try:
            # if domain basetypes are not loaded, this insert will fail
            await self.con.execute(
                'INSERT INTO test (num) VALUES ($1)', ([1, 2],))
        finally:
            await self.con.execute('''
                DROP TABLE IF EXISTS test;
                DROP DOMAIN IF EXISTS num_array;
            ''')
