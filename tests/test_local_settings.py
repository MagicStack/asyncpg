# Copyright (C) 2016-present the asyncpg authors and contributors
# <see AUTHORS file>
#
# This module is part of asyncpg and is released under
# the Apache 2.0 License: http://www.apache.org/licenses/LICENSE-2.0


import asyncpg

from asyncpg import _testbase as tb
from asyncpg import exceptions


_SYNC = b'S\x00\x00\x00\x04'
_FLUSH = b'H\x00\x00\x00\x04'
_SETTING = 'asyncpg_test.tenant'


class _Wire:
    """Counts what the client writes: each write, and each Sync in it."""

    def __init__(self, con):
        self.writes = []
        transport = con._transport
        self._transport = transport
        self._write = transport.write

        def write(data):
            self.writes.append(bytes(data))
            return self._write(data)

        transport.write = write

    def waits(self):
        """Each Sync or Flush is a wait for the server: one round trip."""
        return self.syncs() + self.flushes()

    def syncs(self):
        return sum(w.count(_SYNC) for w in self.writes)

    def flushes(self):
        return sum(w.count(_FLUSH) for w in self.writes)

    def close(self):
        self._transport.write = self._write


class TestLocalSettings(tb.ConnectedTestCase):

    async def _current(self, con=None):
        con = con or self.con
        return await con.fetchval(
            'SELECT current_setting($1, true)', _SETTING)

    async def test_local_settings_visible_to_the_query(self):
        value = await self.con.fetchval(
            'SELECT current_setting($1)', _SETTING,
            local_settings={_SETTING: 'a'})
        self.assertEqual(value, 'a')

    async def test_local_settings_gone_after_the_query(self):
        await self.con.fetchval(
            'SELECT 1', local_settings={_SETTING: 'a'})
        self.assertIn(await self._current(), (None, ''))

    async def test_local_settings_on_every_door(self):
        settings = {_SETTING: 'b'}
        q = 'SELECT current_setting($1) AS v'
        self.assertEqual(
            (await self.con.fetch(q, _SETTING, local_settings=settings)),
            [('b',)])
        self.assertEqual(
            (await self.con.fetchrow(q, _SETTING, local_settings=settings)),
            ('b',))
        self.assertEqual(
            (await self.con.fetchval(q, _SETTING, local_settings=settings)),
            'b')
        await self.con.execute(
            'CREATE TEMP TABLE ls_seen (v text)')
        status = await self.con.execute(
            "INSERT INTO ls_seen VALUES (current_setting('{}'))".format(
                _SETTING),
            local_settings=settings)
        self.assertEqual(status, 'INSERT 0 1')
        self.assertEqual(
            await self.con.fetchval('SELECT v FROM ls_seen'), 'b')
        self.assertIn(await self._current(), (None, ''))

    async def test_local_settings_several_at_once(self):
        row = await self.con.fetchrow(
            'SELECT current_setting($1), current_setting($2)',
            _SETTING, 'asyncpg_test.other',
            local_settings={_SETTING: 'x', 'asyncpg_test.other': 'y'})
        self.assertEqual(tuple(row), ('x', 'y'))

    async def test_local_settings_one_round_trip(self):
        settings = {_SETTING: 'a'}
        q = 'SELECT current_setting($1)'
        # The first use prepares the query; the cache keeps it.
        await self.con.fetchval(q, _SETTING, local_settings=settings)
        wire = _Wire(self.con)
        try:
            value = await self.con.fetchval(
                q, _SETTING, local_settings=settings)
        finally:
            wire.close()
        self.assertEqual(value, 'a')
        # One round trip: the client writes the settings and the query
        # and waits once, at the one Sync; a Flush would be a second wait.
        self.assertEqual(wire.syncs(), 1)
        self.assertEqual(wire.flushes(), 0)

    async def test_local_settings_failure_runs_nothing(self):
        await self.con.execute('CREATE TEMP TABLE ls_rows (a int)')
        with self.assertRaises(exceptions.UndefinedObjectError):
            # A built-in name that does not exist is refused by set_config.
            await self.con.execute(
                'INSERT INTO ls_rows VALUES ($1)', 1,
                local_settings={'no_such_parameter': 'x'})
        self.assertEqual(
            await self.con.fetchval('SELECT count(*) FROM ls_rows'), 0)
        # The connection is usable afterwards.
        self.assertEqual(await self.con.fetchval('SELECT 1'), 1)

    async def test_local_settings_query_failure_leaves_nothing(self):
        with self.assertRaises(exceptions.DivisionByZeroError):
            await self.con.fetchval(
                'SELECT 1 / 0', local_settings={_SETTING: 'a'})
        self.assertIn(await self._current(), (None, ''))

    async def test_local_settings_in_a_transaction_last_to_its_end(self):
        async with self.con.transaction():
            await self.con.fetchval(
                'SELECT 1', local_settings={_SETTING: 'in-tx'})
            self.assertEqual(await self._current(), 'in-tx')
        self.assertIn(await self._current(), (None, ''))

    async def test_local_settings_without_the_statement_cache(self):
        con = await self.connect(statement_cache_size=0)
        try:
            for value in ('a', 'b'):
                self.assertEqual(
                    await con.fetchval(
                        'SELECT current_setting($1)', _SETTING,
                        local_settings={_SETTING: value}),
                    value)
                self.assertIn(await self._current(con), (None, ''))
        finally:
            await con.close()

    async def test_local_settings_cost_no_round_trip_without_the_cache(self):
        # A pooler in transaction mode needs the statement cache off, so
        # every query is prepared again; the settings must add no wait.
        con = await self.connect(statement_cache_size=0)
        q = 'SELECT current_setting($1, true)'
        try:
            wire = _Wire(con)
            try:
                plain = await con.fetchval(q, _SETTING)
            finally:
                wire.close()
            plain_waits = wire.waits()
            wire = _Wire(con)
            try:
                bound = await con.fetchval(
                    q, _SETTING, local_settings={_SETTING: 'a'})
            finally:
                wire.close()
            self.assertIn(plain, (None, ''))
            self.assertEqual(bound, 'a')
            self.assertEqual(wire.waits(), plain_waits)
        finally:
            await con.close()

    async def test_local_settings_reparse_an_uncached_statement(self):
        # A query too long for the cache is prepared unnamed while the
        # cache is on; the settings' own unnamed statement replaces it on
        # the server, so it is parsed again and still answers.
        con = await self.connect(max_cacheable_statement_size=16)
        q = 'SELECT current_setting($1, true) AS a_long_enough_name'
        try:
            for value in ('a', 'b'):
                self.assertEqual(
                    await con.fetchval(
                        q, _SETTING, local_settings={_SETTING: value}),
                    value)
            self.assertIn(await con.fetchval(q, _SETTING), (None, ''))
        finally:
            await con.close()

    async def test_local_settings_hold_a_bounded_count(self):
        many = {'asyncpg_test.s{}'.format(i): 'v' for i in range(16384)}
        with self.assertRaisesRegex(exceptions.InterfaceError, '16383'):
            await self.con.fetchval('SELECT 1', local_settings=many)
        most = dict(list(many.items())[:16383])
        self.assertEqual(
            await self.con.fetchval(
                "SELECT current_setting('asyncpg_test.s16382')",
                local_settings=most),
            'v')

    async def test_local_settings_are_strings(self):
        with self.assertRaisesRegex(exceptions.InterfaceError, 'str'):
            await self.con.fetchval(
                'SELECT 1', local_settings={_SETTING: 1})

    async def test_local_settings_empty_is_none(self):
        self.assertEqual(
            await self.con.fetchval('SELECT 1', local_settings={}), 1)

    async def test_local_settings_through_a_pool(self):
        pool = await self.create_pool(
            database='postgres', min_size=1, max_size=1)
        try:
            async with pool.acquire() as con:
                self.assertEqual(
                    await con.fetchval(
                        'SELECT current_setting($1)', _SETTING,
                        local_settings={_SETTING: 'pooled'}),
                    'pooled')
            async with pool.acquire() as con:
                self.assertIn(await self._current(con), (None, ''))
        finally:
            await pool.close()

    async def test_local_settings_record_class(self):
        class MyRecord(asyncpg.Record):
            pass

        row = await self.con.fetchrow(
            'SELECT current_setting($1)', _SETTING,
            local_settings={_SETTING: 'r'}, record_class=MyRecord)
        self.assertIsInstance(row, MyRecord)
        self.assertEqual(row[0], 'r')
