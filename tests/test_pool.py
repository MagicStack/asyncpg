# Copyright (C) 2016-present the asyncpg authors and contributors
# <see AUTHORS file>
#
# This module is part of asyncpg and is released under
# the Apache 2.0 License: http://www.apache.org/licenses/LICENSE-2.0


import asyncio
import gc
import inspect
import logging
import os
import pathlib
import platform
import random
import textwrap
import time
import unittest
import weakref
from unittest import mock

import asyncpg
from asyncpg import _testbase as tb
from asyncpg import connect_utils
from asyncpg import connection as pg_connection
from asyncpg import pool as pg_pool
from asyncpg import cluster as pg_cluster

_system = platform.uname().system


POOL_NOMINAL_TIMEOUT = 0.5


class SlowResetConnection(pg_connection.Connection):
    """Connection class to simulate races with Connection.reset()."""
    async def reset(self, *, timeout=None):
        await asyncio.sleep(0.2)
        return await super().reset(timeout=timeout)


class SlowCancelConnection(pg_connection.Connection):
    """Connection class to simulate races with Connection._cancel()."""
    async def _cancel(self, waiter, cancel_waiter=None):
        await asyncio.sleep(0.2)
        return await super()._cancel(waiter, cancel_waiter)


class TestPool(tb.ConnectedTestCase):

    async def wait_for_pool_size(self, pool, size):
        async def wait():
            while pool.get_size() != size:
                await asyncio.sleep(0.01)

        await asyncio.wait_for(wait(), 5)

    async def test_pool_01(self):
        for n in {1, 5, 10, 20, 100}:
            with self.subTest(tasksnum=n):
                pool = await self.create_pool(database='postgres',
                                              init_size=5,
                                              min_size=1,
                                              max_size=10)

                async def worker():
                    con = await pool.acquire()
                    self.assertEqual(await con.fetchval('SELECT 1'), 1)
                    await pool.release(con)

                tasks = [worker() for _ in range(n)]
                await asyncio.gather(*tasks)
                await pool.close()

    async def test_pool_02(self):
        for n in {1, 3, 5, 10, 20, 100}:
            with self.subTest(tasksnum=n):
                async with self.create_pool(database='postgres',
                                            init_size=5,
                                            min_size=1,
                                            max_size=5) as pool:

                    async def worker():
                        con = await pool.acquire(timeout=5)
                        self.assertEqual(await con.fetchval('SELECT 1'), 1)
                        await pool.release(con)

                    tasks = [worker() for _ in range(n)]
                    await asyncio.gather(*tasks)

    async def test_pool_03(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        con = await pool.acquire(timeout=1)
        with self.assertRaises(asyncio.TimeoutError):
            await pool.acquire(timeout=0.03)

        pool.terminate()
        del con

    async def test_pool_04(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        con = await pool.acquire(timeout=POOL_NOMINAL_TIMEOUT)

        # Manual termination of pool connections releases the
        # pool item immediately.
        con.terminate()
        self.assertIsNone(pool._holders[0]._con)
        self.assertIsNone(pool._holders[0]._in_use)

        con = await pool.acquire(timeout=POOL_NOMINAL_TIMEOUT)
        self.assertEqual(await con.fetchval('SELECT 1'), 1)

        await con.close()
        self.assertIsNone(pool._holders[0]._con)
        self.assertIsNone(pool._holders[0]._in_use)
        # Calling release should not hurt.
        await pool.release(con)

        pool.terminate()

    async def test_pool_05(self):
        for n in {1, 3, 5, 10, 20, 100}:
            with self.subTest(tasksnum=n):
                pool = await self.create_pool(database='postgres',
                                              init_size=5,
                                              min_size=1,
                                              max_size=10)

                async def worker():
                    async with pool.acquire() as con:
                        self.assertEqual(await con.fetchval('SELECT 1'), 1)

                tasks = [worker() for _ in range(n)]
                await asyncio.gather(*tasks)
                await pool.close()

    async def test_pool_06(self):
        fut = asyncio.Future()

        async def setup(con):
            fut.set_result(con)

        async with self.create_pool(database='postgres',
                                    init_size=5, min_size=1, max_size=5,
                                    setup=setup) as pool:
            async with pool.acquire() as con:
                pass

        self.assertIs(con, await fut)

    async def test_pool_07(self):
        cons = set()
        connect_called = 0
        init_called = 0
        setup_called = 0
        reset_called = 0

        async def connect(*args, **kwargs):
            nonlocal connect_called
            connect_called += 1
            return await pg_connection.connect(*args, **kwargs)

        async def setup(con):
            nonlocal setup_called
            if con._con not in cons:  # `con` is `PoolConnectionProxy`.
                raise RuntimeError('init was not called before setup')
            setup_called += 1

        async def init(con):
            nonlocal init_called
            if con in cons:
                raise RuntimeError('init was called more than once')
            cons.add(con)
            init_called += 1

        async def reset(con):
            nonlocal reset_called
            reset_called += 1

        async def user(pool):
            async with pool.acquire() as con:
                if con._con not in cons:  # `con` is `PoolConnectionProxy`.
                    raise RuntimeError('init was not called')

        async with self.create_pool(database='postgres',
                                    init_size=2,
                                    min_size=1, max_size=5,
                                    connect=connect,
                                    init=init,
                                    setup=setup,
                                    reset=reset) as pool:
            users = asyncio.gather(*[user(pool) for _ in range(10)])
            await users

        self.assertEqual(len(cons), 5)
        self.assertEqual(connect_called, 5)
        self.assertEqual(init_called, 5)
        self.assertEqual(setup_called, 10)
        self.assertEqual(reset_called, 10)

        async def bad_connect(*args, **kwargs):
            return 1

        with self.assertRaisesRegex(
            asyncpg.InterfaceError,
            "expected pool connect callback to return an instance of "
            "'asyncpg\\.connection\\.Connection', got 'int'"
        ):
            await self.create_pool(database='postgres', connect=bad_connect)

    async def test_pool_08(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        con = await pool.acquire(timeout=POOL_NOMINAL_TIMEOUT)
        with self.assertRaisesRegex(asyncpg.InterfaceError, 'is not a member'):
            await pool.release(con._con)

    async def test_pool_09(self):
        pool1 = await self.create_pool(database='postgres',
                                       init_size=1, min_size=1, max_size=1)

        pool2 = await self.create_pool(database='postgres',
                                       init_size=1, min_size=1, max_size=1)

        try:
            con = await pool1.acquire(timeout=POOL_NOMINAL_TIMEOUT)
            with self.assertRaisesRegex(asyncpg.InterfaceError,
                                        'is not a member'):
                await pool2.release(con)
        finally:
            await pool1.release(con)

        await pool1.close()
        await pool2.close()

    async def test_pool_10(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        con = await pool.acquire()
        await pool.release(con)
        await pool.release(con)

        await pool.close()

    async def test_pool_11(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        async with pool.acquire() as con:
            self.assertIn(repr(con._con), repr(con))  # Test __repr__.

            ps = await con.prepare('SELECT 1')
            txn = con.transaction()
            async with con.transaction():
                cur = await con.cursor('SELECT 1')
                ps_cur = await ps.cursor()

        self.assertIn('[released]', repr(con))

        with self.assertRaisesRegex(
                asyncpg.InterfaceError,
                r'cannot call Connection\.execute.*released back to the pool'):

            con.execute('select 1')

        for meth in ('fetchval', 'fetchrow', 'fetch', 'explain',
                     'get_query', 'get_statusmsg', 'get_parameters',
                     'get_attributes'):
            with self.assertRaisesRegex(
                    asyncpg.InterfaceError,
                    r'cannot call PreparedStatement\.{meth}.*released '
                    r'back to the pool'.format(meth=meth)):

                getattr(ps, meth)()

        for c in (cur, ps_cur):
            for meth in ('fetch', 'fetchrow'):
                with self.assertRaisesRegex(
                        asyncpg.InterfaceError,
                        r'cannot call Cursor\.{meth}.*released '
                        r'back to the pool'.format(meth=meth)):

                    getattr(c, meth)()

            with self.assertRaisesRegex(
                    asyncpg.InterfaceError,
                    r'cannot call Cursor\.forward.*released '
                    r'back to the pool'):

                c.forward(1)

        for meth in ('start', 'commit', 'rollback'):
            with self.assertRaisesRegex(
                    asyncpg.InterfaceError,
                    r'cannot call Transaction\.{meth}.*released '
                    r'back to the pool'.format(meth=meth)):

                getattr(txn, meth)()

        await pool.close()

    async def test_pool_12(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        async with pool.acquire() as con:
            self.assertTrue(isinstance(con, pg_connection.Connection))
            self.assertFalse(isinstance(con, list))

        await pool.close()

    async def test_pool_13(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        async with pool.acquire() as con:
            self.assertIn('Execute an SQL command', con.execute.__doc__)
            self.assertEqual(con.execute.__name__, 'execute')

            self.assertIn(
                str(inspect.signature(con.execute))[1:],
                str(inspect.signature(pg_connection.Connection.execute)))

        await pool.close()

    def test_pool_init_run_until_complete(self):
        pool_init = self.create_pool(database='postgres')
        pool = self.loop.run_until_complete(pool_init)
        self.assertIsInstance(pool, asyncpg.pool.Pool)

    async def test_pool_exception_in_setup_and_init(self):
        class Error(Exception):
            pass

        async def setup(con):
            nonlocal setup_calls, last_con
            last_con = con
            setup_calls += 1
            if setup_calls > 1:
                cons.append(con)
            else:
                cons.append('error')
                raise Error

        with self.subTest(method='setup'):
            setup_calls = 0
            last_con = None
            cons = []
            async with self.create_pool(database='postgres',
                                        init_size=1, min_size=1, max_size=1,
                                        setup=setup) as pool:
                with self.assertRaises(Error):
                    await pool.acquire()
                self.assertTrue(last_con.is_closed())

                async with pool.acquire() as con:
                    self.assertEqual(cons, ['error', con])

        with self.subTest(method='init'):
            setup_calls = 0
            last_con = None
            cons = []
            async with self.create_pool(database='postgres',
                                        init_size=0, min_size=0, max_size=1,
                                        init=setup) as pool:
                with self.assertRaises(Error):
                    await pool.acquire()
                self.assertTrue(last_con.is_closed())

                async with pool.acquire() as con:
                    self.assertEqual(await con.fetchval('select 1::int'), 1)
                    self.assertEqual(cons, ['error', con._con])

    async def test_pool_auth(self):
        if not self.cluster.is_managed():
            self.skipTest('unmanaged cluster')

        self.cluster.reset_hba()

        if _system != 'Windows':
            self.cluster.add_hba_entry(
                type='local',
                database='postgres', user='pooluser',
                auth_method='md5')

        self.cluster.add_hba_entry(
            type='host', address='127.0.0.1/32',
            database='postgres', user='pooluser',
            auth_method='md5')

        self.cluster.add_hba_entry(
            type='host', address='::1/128',
            database='postgres', user='pooluser',
            auth_method='md5')

        self.cluster.reload()

        try:
            await self.con.execute('''
                CREATE ROLE pooluser WITH LOGIN PASSWORD 'poolpassword'
            ''')

            pool = await self.create_pool(database='postgres',
                                          user='pooluser',
                                          password='poolpassword',
                                          init_size=5, min_size=1, max_size=10)

            async def worker():
                con = await pool.acquire()
                self.assertEqual(await con.fetchval('SELECT 1'), 1)
                await pool.release(con)

            tasks = [worker() for _ in range(5)]
            await asyncio.gather(*tasks)
            await pool.close()

        finally:
            await self.con.execute('DROP ROLE pooluser')

            # Reset cluster's pg_hba.conf since we've meddled with it
            self.cluster.trust_local_connections()
            self.cluster.reload()

    async def test_pool_handles_task_cancel_in_acquire_with_timeout(self):
        # See https://github.com/MagicStack/asyncpg/issues/547
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        async def worker():
            async with pool.acquire(timeout=100):
                pass

        # Schedule task
        task = self.loop.create_task(worker())
        # Yield to task, but cancel almost immediately
        await asyncio.sleep(0.00000000001)
        # Cancel the worker.
        task.cancel()
        # Wait to make sure the cleanup has completed.
        await asyncio.sleep(0.4)
        # Check that the connection has been returned to the pool.
        self.assertEqual(pool._queue.qsize(), 1)

    async def test_pool_handles_task_cancel_in_release(self):
        # Use SlowResetConnectionPool to simulate
        # the Task.cancel() and __aexit__ race.
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1,
                                      connection_class=SlowResetConnection)

        async def worker():
            async with pool.acquire():
                pass

        task = self.loop.create_task(worker())
        # Let the worker() run.
        await asyncio.sleep(0.1)
        # Cancel the worker.
        task.cancel()
        # Wait to make sure the cleanup has completed.
        await asyncio.sleep(0.4)
        # Check that the connection has been returned to the pool.
        self.assertEqual(pool._queue.qsize(), 1)

    async def test_pool_handles_query_cancel_in_release(self):
        # Use SlowResetConnectionPool to simulate
        # the Task.cancel() and __aexit__ race.
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1,
                                      connection_class=SlowCancelConnection)

        async def worker():
            async with pool.acquire() as con:
                await con.execute('SELECT pg_sleep(10)')

        task = self.loop.create_task(worker())
        # Let the worker() run.
        await asyncio.sleep(0.1)
        # Cancel the worker.
        task.cancel()
        # Wait to make sure the cleanup has completed.
        await asyncio.sleep(0.5)
        # Check that the connection has been returned to the pool.
        self.assertEqual(pool._queue.qsize(), 1)

    async def test_pool_release_timeout_during_cancellation(self):
        pool = await self.create_pool(database='postgres',
                                      min_size=1, max_size=1)
        con = await pool.acquire()
        cancel_started = asyncio.Event()

        async def cancel(**kwargs):
            cancel_started.set()
            await self.loop.create_future()

        with mock.patch.object(connect_utils, '_cancel', cancel):
            with self.assertRaises(asyncio.TimeoutError):
                await con.execute('SELECT pg_sleep(10)', timeout=0.01)
            await cancel_started.wait()

            with self.assertRaises(asyncio.TimeoutError):
                await pool.release(con, timeout=0.05)

        async with pool.acquire(timeout=1) as replacement:
            self.assertEqual(await replacement.fetchval('SELECT 1'), 1)

    async def test_pool_release_after_background_cancel_timeout(self):
        pool = await self.create_pool(database='postgres',
                                      min_size=1, max_size=1,
                                      command_timeout=0.1)
        con = await pool.acquire()
        cancel_started = asyncio.Event()

        async def cancel(**kwargs):
            cancel_started.set()
            await self.loop.create_future()

        with mock.patch.object(connect_utils, '_cancel', cancel):
            with self.assertRaises(asyncio.TimeoutError):
                await con.execute('SELECT pg_sleep(10)', timeout=0.01)
            await cancel_started.wait()
            await asyncio.wait_for(pool.release(con), 1)

        async with pool.acquire(timeout=1) as replacement:
            self.assertEqual(await replacement.fetchval('SELECT 1'), 1)

    async def test_pool_no_acquire_deadlock(self):
        async with self.create_pool(database='postgres',
                                    init_size=1, min_size=1, max_size=1,
                                    max_queries=1) as pool:

            async def sleep_and_release():
                async with pool.acquire() as con:
                    await con.execute('SELECT pg_sleep(1)')

            asyncio.ensure_future(sleep_and_release())
            await asyncio.sleep(0.5)

            async with pool.acquire() as con:
                await con.fetchval('SELECT 1')

    async def test_pool_config_persistence(self):
        N = 100
        cons = set()

        class MyConnection(asyncpg.Connection):
            async def foo(self):
                return 42

            async def fetchval(self, query):
                res = await super().fetchval(query)
                return res + 1

        async def test(pool):
            async with pool.acquire() as con:
                self.assertEqual(await con.fetchval('SELECT 1'), 2)
                self.assertEqual(await con.foo(), 42)
                self.assertTrue(isinstance(con, MyConnection))
                self.assertEqual(con._con._config.statement_cache_size, 3)
                cons.add(con)

        async with self.create_pool(
                database='postgres', init_size=10, min_size=1, max_size=10,
                max_queries=1, connection_class=MyConnection,
                statement_cache_size=3) as pool:

            await asyncio.gather(*[test(pool) for _ in range(N)])

        self.assertEqual(len(cons), N)

    async def test_pool_release_in_xact(self):
        """Test that Connection.reset() closes any open transaction."""
        async with self.create_pool(database='postgres',
                                    init_size=1,
                                    min_size=1,
                                    max_size=1) as pool:
            async def get_xact_id(con):
                return await con.fetchval('select txid_current()')

            with self.assertLoopErrorHandlerCalled('an active transaction'):
                async with pool.acquire() as con:
                    real_con = con._con  # unwrap PoolConnectionProxy

                    id1 = await get_xact_id(con)

                    tr = con.transaction()
                    self.assertIsNone(con._con._top_xact)
                    await tr.start()
                    self.assertIs(real_con._top_xact, tr)

                    id2 = await get_xact_id(con)
                    self.assertNotEqual(id1, id2)

            self.assertIsNone(real_con._top_xact)

            async with pool.acquire() as con:
                self.assertIs(con._con, real_con)
                self.assertIsNone(con._con._top_xact)
                id3 = await get_xact_id(con)
                self.assertNotEqual(id2, id3)

    async def test_pool_connection_methods(self):
        async def test_fetch(pool):
            i = random.randint(0, 20)
            await asyncio.sleep(random.random() / 100)
            r = await pool.fetch('SELECT {}::int'.format(i))
            self.assertEqual(r, [(i,)])
            return 1

        async def test_fetchrow(pool):
            i = random.randint(0, 20)
            await asyncio.sleep(random.random() / 100)
            r = await pool.fetchrow('SELECT {}::int'.format(i))
            self.assertEqual(r, (i,))
            return 1

        async def test_fetchval(pool):
            i = random.randint(0, 20)
            await asyncio.sleep(random.random() / 100)
            r = await pool.fetchval('SELECT {}::int'.format(i))
            self.assertEqual(r, i)
            return 1

        async def test_execute(pool):
            await asyncio.sleep(random.random() / 100)
            r = await pool.execute('SELECT generate_series(0, 10)')
            self.assertEqual(r, 'SELECT {}'.format(11))
            return 1

        async def test_execute_with_arg(pool):
            i = random.randint(0, 20)
            await asyncio.sleep(random.random() / 100)
            r = await pool.execute('SELECT generate_series(0, $1)', i)
            self.assertEqual(r, 'SELECT {}'.format(i + 1))
            return 1

        async def run(N, meth):
            async with self.create_pool(database='postgres',
                                        init_size=5,
                                        min_size=0,
                                        max_size=10) as pool:

                coros = [meth(pool) for _ in range(N)]
                res = await asyncio.gather(*coros)
                self.assertEqual(res, [1] * N)

        methods = [test_fetch, test_fetchrow, test_fetchval,
                   test_execute, test_execute_with_arg]

        with tb.silence_asyncio_long_exec_warning():
            for method in methods:
                with self.subTest(method=method.__name__):
                    await run(200, method)

    async def test_pool_connection_execute_many(self):
        async def worker(pool):
            await asyncio.sleep(random.random() / 100)
            await pool.executemany('''
                INSERT INTO exmany VALUES($1, $2)
            ''', [
                ('a', 1), ('b', 2), ('c', 3), ('d', 4)
            ])
            return 1

        N = 200

        async with self.create_pool(database='postgres',
                                    init_size=5,
                                    min_size=0,
                                    max_size=10) as pool:

            await pool.execute('CREATE TABLE exmany (a text, b int)')
            try:

                coros = [worker(pool) for _ in range(N)]
                res = await asyncio.gather(*coros)
                self.assertEqual(res, [1] * N)

                n_rows = await pool.fetchval('SELECT count(*) FROM exmany')
                self.assertEqual(n_rows, N * 4)

            finally:
                await pool.execute('DROP TABLE exmany')

    async def test_pool_max_inactive_time_01(self):
        async with self.create_pool(
                database='postgres', init_size=1, min_size=0, max_size=1,
                max_inactive_connection_lifetime=0.1) as pool:

            # Test that it's OK if a query takes longer time to execute
            # than `max_inactive_connection_lifetime`.

            con = pool._holders[0]._con

            for _ in range(3):
                await pool.execute('SELECT pg_sleep(0.5)')
                self.assertIs(pool._holders[0]._con, con)

                self.assertEqual(
                    await pool.execute('SELECT 1::int'),
                    'SELECT 1')
                self.assertIs(pool._holders[0]._con, con)

    async def test_pool_max_inactive_time_02(self):
        async with self.create_pool(
                database='postgres', init_size=1, min_size=0, max_size=1,
                max_inactive_connection_lifetime=0.5) as pool:

            # Test that we have a new connection after pool not
            # being used longer than `max_inactive_connection_lifetime`.

            con = pool._holders[0]._con

            self.assertEqual(
                await pool.execute('SELECT 1::int'),
                'SELECT 1')
            self.assertIs(pool._holders[0]._con, con)

            await asyncio.sleep(1)
            self.assertIs(pool._holders[0]._con, None)

            self.assertEqual(
                await pool.execute('SELECT 1::int'),
                'SELECT 1')
            self.assertIsNot(pool._holders[0]._con, con)

    async def test_pool_max_inactive_time_03(self):
        async with self.create_pool(
                database='postgres', init_size=1, min_size=0, max_size=1,
                max_inactive_connection_lifetime=1) as pool:

            # Test that we start counting inactive time *after*
            # the connection is being released back to the pool.

            con = pool._holders[0]._con

            await pool.execute('SELECT pg_sleep(0.5)')
            await asyncio.sleep(0.6)

            self.assertIs(pool._holders[0]._con, con)

            self.assertEqual(
                await pool.execute('SELECT 1::int'),
                'SELECT 1')
            self.assertIs(pool._holders[0]._con, con)

    async def test_pool_max_inactive_time_04(self):
        # Chaos test for max_inactive_connection_lifetime.
        DURATION = 2.0
        START = time.monotonic()
        N = 0

        async def worker(pool):
            nonlocal N
            await asyncio.sleep(random.random() / 10 + 0.1)
            async with pool.acquire() as con:
                if random.random() > 0.5:
                    await con.execute('SELECT pg_sleep({:.2f})'.format(
                        random.random() / 10))
                self.assertEqual(
                    await con.fetchval('SELECT 42::int'),
                    42)

            if time.monotonic() - START < DURATION:
                await worker(pool)

            N += 1

        async with self.create_pool(
                database='postgres', init_size=10, min_size=0, max_size=30,
                max_inactive_connection_lifetime=0.1) as pool:

            workers = [worker(pool) for _ in range(50)]
            await asyncio.gather(*workers)

        self.assertGreaterEqual(N, 50)

    async def test_pool_max_inactive_time_05(self):
        # Test that idle never-acquired connections abide by
        # the max inactive lifetime.
        connections = {}

        async def init(con):
            terminated = asyncio.Event()
            connections[con] = terminated
            con.add_termination_listener(lambda _: terminated.set())

        async with self.create_pool(
                database='postgres', init_size=2, min_size=0, max_size=2,
                init=init,
                max_inactive_connection_lifetime=0.2) as pool:

            # A connection may expire while the remaining connections are
            # still being initialized, so observe termination from init().
            self.assertEqual(len(connections), 2)

            await asyncio.wait_for(
                asyncio.gather(*(event.wait()
                                 for event in connections.values())),
                timeout=5)

            for con in connections:
                self.assertTrue(con.is_closed())
            for holder in pool._holders:
                self.assertIsNone(holder._con)

    async def test_pool_min_size_keeps_connections_alive(self):
        # Test that min_size prevents idle connections from being closed.
        async with self.create_pool(
                database='postgres', init_size=2, min_size=2, max_size=2,
                max_inactive_connection_lifetime=0.2) as pool:

            con0 = pool._holders[0]._con
            con1 = pool._holders[1]._con
            self.assertIsNotNone(con0)
            self.assertIsNotNone(con1)

            await asyncio.sleep(0.5)

            # Connections should be kept alive because pool size == min_size.
            self.assertIs(pool._holders[0]._con, con0)
            self.assertIs(pool._holders[1]._con, con1)

    async def test_pool_min_size_partial_keep(self):
        # When the pool has more connections than min_size, only the excess
        # connections should be allowed to expire; the min_size ones are kept.
        async with self.create_pool(
                database='postgres', init_size=3, min_size=1, max_size=3,
                max_inactive_connection_lifetime=0.2) as pool:

            # Exercise release timers for all three connections.
            c1 = await pool.acquire()
            c2 = await pool.acquire()
            c3 = await pool.acquire()
            await pool.release(c1)
            await pool.release(c2)
            await pool.release(c3)

            self.assertEqual(pool.get_size(), 3)

            await asyncio.sleep(0.5)

            # Only min_size (1) connection should survive.
            self.assertEqual(pool.get_size(), 1)

    async def test_pool_implicit_init_size(self):
        # Existing small, large, and lazy pool configurations still work.
        for size in (0, 1, 20):
            with self.subTest(size=size):
                async with asyncpg.create_pool(
                    **self.get_connection_spec(),
                    min_size=size, max_size=max(1, size),
                ) as pool:
                    self.assertEqual(pool.get_init_size(), size)
                    self.assertEqual(pool.get_size(), size)

    async def test_pool_min_size_reuses_retained_connections(self):
        async with self.create_pool(
            init_size=3, min_size=1, max_size=3,
            max_inactive_connection_lifetime=0.05,
        ) as pool:
            await self.wait_for_pool_size(pool, 1)
            retained = next(h._con for h in pool._holders if h.is_connected())

            for _ in range(2):
                async with pool.acquire() as con:
                    self.assertIs(con._con, retained)
                    self.assertEqual(await con.fetchval('SELECT 42'), 42)
                await asyncio.sleep(0.1)
                self.assertEqual(pool.get_size(), 1)

    async def test_pool_shutdown_cleans_idle_connections(self):
        class WeakPool(pg_pool.Pool):
            pass

        for action in ('close', 'terminate'):
            for floor in (0, 1):
                with self.subTest(action=action, floor=floor):
                    pool = await tb.create_pool(
                        **self.get_connection_spec(), pool_class=WeakPool,
                        init_size=1, min_size=floor, max_size=1,
                        max_inactive_connection_lifetime=0.05,
                    )
                    try:
                        if action == 'close':
                            await pool.close()
                        else:
                            pool.terminate()
                        self.assertIsNone(pool._holders[0]._con)
                        self.assertIsNone(pool._holders[0]._inactive_callback)
                    finally:
                        pool.terminate()

                    ref = weakref.ref(pool)
                    del pool
                    gc.collect()
                    self.assertIsNone(ref())

    async def test_pool_gc_does_not_restore_min_size(self):
        for inactive_timeout in (0, 0.05):
            with self.subTest(inactive_timeout=inactive_timeout):
                connections = []
                maintenance_pools = []

                class WeakPool(pg_pool.Pool):
                    async def _maintain_min_size(self):
                        maintenance_pools.append(self)
                        await super()._maintain_min_size()

                async def connect(*args, **kwargs):
                    con = await pg_connection.connect(*args, **kwargs)
                    connections.append(weakref.ref(con))
                    return con

                pool = await tb.create_pool(
                    **self.get_connection_spec(), pool_class=WeakPool,
                    init_size=2, min_size=2, max_size=2, connect=connect,
                    max_inactive_connection_lifetime=inactive_timeout,
                )
                ref = weakref.ref(pool)
                try:
                    if inactive_timeout:
                        await asyncio.sleep(inactive_timeout * 2)
                    self.assertTrue(all(h._inactive_callback is None
                                        for h in pool._holders))
                    del pool
                    with self.assertWarnsRegex(ResourceWarning,
                                               'unclosed connection'):
                        gc.collect()

                    # Give any incorrectly scheduled maintenance task time
                    # to reconnect, then ensure no new connections appeared.
                    await asyncio.sleep(0.1)
                    self.assertFalse(maintenance_pools)
                    self.assertEqual(len(connections), 2)
                    self.assertIsNone(ref())
                    self.assertTrue(all(con() is None for con in connections))
                finally:
                    remaining = ref()
                    if remaining is not None:
                        await remaining.close()
                    for remaining in maintenance_pools:
                        await remaining.close()
                    maintenance_pools.clear()

    async def test_pool_min_size_restored_after_recycling(self):
        for cause in ('max_queries', 'expire', 'close', 'terminate'):
            with self.subTest(cause=cause):
                async with self.create_pool(
                    init_size=1, min_size=1, max_size=1,
                    max_queries=1 if cause == 'max_queries' else 50000,
                    max_inactive_connection_lifetime=0,
                ) as pool:
                    async with pool.acquire() as con:
                        old_con = con._con
                        await con.fetchval('SELECT 42')
                        if cause == 'expire':
                            await pool.expire_connections()
                        elif cause == 'close':
                            await con.close()
                        elif cause == 'terminate':
                            con.terminate()

                    await self.wait_for_pool_size(pool, 1)
                    self.assertIsNot(pool._holders[0]._con, old_con)
                    self.assertTrue(old_con.is_closed())

    async def test_pool_min_size_restored_after_idle_connection_loss(self):
        async with self.create_pool(
            init_size=1, min_size=1, max_size=1,
            max_inactive_connection_lifetime=0,
        ) as pool:
            old_con = pool._holders[0]._con
            terminated = asyncio.Event()
            old_con.add_termination_listener(lambda con: terminated.set())

            await self.con.execute(
                'SELECT pg_terminate_backend($1)', old_con.get_server_pid())
            await asyncio.wait_for(terminated.wait(), 5)
            await self.wait_for_pool_size(pool, 1)
            self.assertIsNot(pool._holders[0]._con, old_con)
            self.assertEqual(await pool.fetchval('SELECT 42'), 42)

    async def test_pool_min_size_retries_failed_reconnect(self):
        offline = False
        attempted = asyncio.Event()

        async def connect(*args, **kwargs):
            if offline:
                attempted.set()
                raise OSError('server temporarily unavailable')
            return await pg_connection.connect(*args, **kwargs)

        async with self.create_pool(
            init_size=1, min_size=1, max_size=1, connect=connect,
        ) as pool:
            offline = True
            with self.assertLogs('asyncpg.pool', level='WARNING'):
                pool._holders[0]._con.terminate()
                await asyncio.wait_for(attempted.wait(), 5)
            self.assertEqual(pool.get_size(), 0)

            offline = False
            await self.wait_for_pool_size(pool, 1)
            self.assertEqual(await pool.fetchval('SELECT 42'), 42)

    async def test_pool_min_size_backs_off_on_target_attribute_mismatch(self):
        offline = False
        attempts = 0
        delays = asyncio.Queue()
        resume = asyncio.Queue()
        real_sleep = asyncio.sleep

        async def connect(*args, **kwargs):
            nonlocal attempts
            if offline:
                attempts += 1
                raise asyncpg.TargetServerAttributeNotMatched(
                    'primary temporarily unavailable')
            return await pg_connection.connect(*args, **kwargs)

        async def retry_sleep(delay):
            if asyncio.current_task() is not pool._maintenance_task:
                return await real_sleep(delay)
            delays.put_nowait(delay)
            await resume.get()

        async with self.create_pool(
            init_size=1, min_size=1, max_size=1, connect=connect,
            target_session_attrs='primary',
        ) as pool:
            offline = True
            with self.assertLogs('asyncpg.pool', level='WARNING') as logs, \
                    mock.patch.object(pg_pool.asyncio, 'sleep', retry_sleep):
                pool._holders[0]._con.terminate()
                # Other tasks keep using the real sleep while maintenance
                # retries are controlled by the test.
                await asyncio.wait_for(asyncio.sleep(0), 5)
                for i, expected in enumerate((1, 2, 4, 8, 16, 32, 60, 60), 1):
                    delay = await asyncio.wait_for(delays.get(), 5)
                    self.assertEqual(delay, expected)
                    self.assertEqual(attempts, i)
                    self.assertEqual(pool.get_size(), 0)
                    self.assertEqual(pool._queue.qsize(), 1)
                    if i < 8:
                        resume.put_nowait(None)

                offline = False
                maintenance = pool._maintenance_task
                resume.put_nowait(None)
                await asyncio.wait_for(maintenance, 5)
            self.assertEqual(len(logs.records), 8)
            self.assertEqual(pool.get_size(), 1)
            self.assertEqual(await pool.fetchval('SELECT 42'), 42)

    async def test_pool_floor_reconnect_honors_expired_generation(self):
        started = asyncio.Event()
        resume = asyncio.Event()
        attempts = 0

        async def init(con):
            nonlocal attempts
            attempts += 1
            if attempts == 2:
                started.set()
                await resume.wait()

        async with self.create_pool(
            init_size=1, min_size=1, max_size=1, init=init,
            server_settings={'application_name': 'old_pool_args'},
        ) as pool:
            pool._holders[0]._con.terminate()
            await asyncio.wait_for(started.wait(), 5)
            pool.set_connect_args(**self.get_connection_spec({
                'server_settings': {'application_name': 'new_pool_args'},
            }))
            await pool.expire_connections()
            resume.set()
            await self.wait_for_pool_size(pool, 1)

            async with pool.acquire() as con:
                self.assertEqual(con.get_settings().application_name,
                                 'new_pool_args')

    async def test_pool_min_size_retries_closed_connection(self):
        offline = False
        attempted = asyncio.Event()

        async def init(con):
            if offline:
                await con.close()
                attempted.set()

        async with self.create_pool(
            init_size=1, min_size=1, max_size=1, init=init,
        ) as pool:
            offline = True
            with self.assertLogs('asyncpg.pool', level='WARNING'):
                pool._holders[0]._con.terminate()
                await asyncio.wait_for(attempted.wait(), 5)
            self.assertEqual(pool.get_size(), 0)

            offline = False
            await self.wait_for_pool_size(pool, 1)
            self.assertEqual(await pool.fetchval('SELECT 42'), 42)

    async def test_pool_min_size_restored_after_multiple_losses(self):
        async with self.create_pool(
            init_size=3, min_size=3, max_size=5,
        ) as pool:
            old_connections = {
                h._con for h in pool._holders if h.is_connected()
            }
            for con in old_connections:
                con.terminate()

            async def worker():
                async with pool.acquire() as con:
                    self.assertLessEqual(pool.get_size(), pool.get_max_size())
                    self.assertEqual(await con.fetchval('SELECT 42'), 42)

            await asyncio.gather(*(worker() for _ in range(10)))
            self.assertGreaterEqual(pool.get_size(), pool.get_min_size())
            self.assertTrue(all(h._con not in old_connections
                                for h in pool._holders if h.is_connected()))

    async def test_pool_shutdown_cancels_floor_reconnect(self):
        for action in ('close', 'terminate'):
            with self.subTest(action=action):
                started = asyncio.Event()
                cancelled = asyncio.Event()

                async def connect(*args, **kwargs):
                    if started.is_set():
                        self.fail('duplicate background connection attempt')
                    if pool is not None:
                        started.set()
                        try:
                            await asyncio.Future()
                        finally:
                            cancelled.set()
                    return await pg_connection.connect(*args, **kwargs)

                pool = None
                pool = await self.create_pool(
                    init_size=1, min_size=1, max_size=1, connect=connect,
                )
                pool._holders[0]._con.terminate()
                await asyncio.wait_for(started.wait(), 5)

                # The background connector reserves the holder, so an
                # acquirer must wait rather than exceed max_size.
                with self.assertRaises(asyncio.TimeoutError):
                    await pool.acquire(timeout=0.05)

                if action == 'close':
                    await pool.close()
                else:
                    pool.terminate()
                await asyncio.wait_for(cancelled.wait(), 5)
                self.assertTrue(pool.is_closing())
                self.assertEqual(pool.get_size(), 0)

    async def test_pool_min_size_zero_allows_full_expiry(self):
        # When min_size=0, all idle connections are allowed to expire.
        async with self.create_pool(
                database='postgres', init_size=2, min_size=0, max_size=2,
                max_inactive_connection_lifetime=0.2) as pool:

            self.assertIsNotNone(pool._holders[0]._con)
            self.assertIsNotNone(pool._holders[1]._con)

            await asyncio.sleep(0.5)

            self.assertIs(pool._holders[0]._con, None)
            self.assertIs(pool._holders[1]._con, None)

    async def test_pool_min_size_validation(self):
        # init_size < min_size should raise.
        with self.assertRaisesRegex(ValueError,
                                    'init_size is smaller than min_size'):
            await self.create_pool(
                database='postgres', init_size=1, min_size=2, max_size=5)

        # min_size > max_size should raise.
        with self.assertRaisesRegex(ValueError,
                                    'min_size is greater than max_size'):
            await self.create_pool(
                database='postgres', init_size=3, min_size=3, max_size=2)

        # init_size > max_size should raise.
        with self.assertRaisesRegex(ValueError,
                                    'init_size is greater than max_size'):
            await self.create_pool(
                database='postgres', init_size=5, min_size=1, max_size=3)

        # init_size < 0 should raise.
        with self.assertRaisesRegex(
                ValueError,
                'init_size is expected to be greater or equal to zero'):
            await self.create_pool(
                database='postgres', init_size=-1, min_size=0, max_size=3)

    async def test_pool_init_size_and_min_size_getters(self):
        async with self.create_pool(
                database='postgres',
                init_size=3,
                min_size=2,
                max_size=5) as pool:
            self.assertEqual(pool.get_init_size(), 3)
            self.assertEqual(pool.get_min_size(), 2)
            self.assertEqual(pool.get_max_size(), 5)
            self.assertEqual(pool.get_size(), 3)

    async def test_pool_min_size_reconnect_after_expiry(self):
        # Connections kept alive by min_size should still be functional.
        async with self.create_pool(
                database='postgres', init_size=1, min_size=1, max_size=1,
                max_inactive_connection_lifetime=0.2) as pool:

            con_before = pool._holders[0]._con
            self.assertIsNotNone(con_before)

            await asyncio.sleep(0.5)

            # Connection must still be alive due to min_size=1.
            self.assertIs(pool._holders[0]._con, con_before)

            # And it must still work.
            result = await pool.fetchval('SELECT 42::int')
            self.assertEqual(result, 42)

    async def test_pool_handles_inactive_connection_errors(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=0, max_size=1)

        con = await pool.acquire(timeout=POOL_NOMINAL_TIMEOUT)

        true_con = con._con

        await pool.release(con)

        # we simulate network error by terminating the connection
        true_con.terminate()

        # now pool should reopen terminated connection
        async with pool.acquire(timeout=POOL_NOMINAL_TIMEOUT) as con:
            self.assertEqual(await con.fetchval('SELECT 1'), 1)
            await con.close()

        await pool.close()

    async def test_pool_size_and_capacity(self):
        async with self.create_pool(
            database='postgres',
            init_size=2,
            min_size=1,
            max_size=3,
        ) as pool:
            self.assertEqual(pool.get_init_size(), 2)
            self.assertEqual(pool.get_min_size(), 1)
            self.assertEqual(pool.get_max_size(), 3)
            self.assertEqual(pool.get_size(), 2)
            self.assertEqual(pool.get_idle_size(), 2)

            async with pool.acquire():
                self.assertEqual(pool.get_idle_size(), 1)

                async with pool.acquire():
                    self.assertEqual(pool.get_idle_size(), 0)

                    async with pool.acquire():
                        self.assertEqual(pool.get_size(), 3)
                        self.assertEqual(pool.get_idle_size(), 0)

    async def test_pool_closing(self):
        async with self.create_pool() as pool:
            self.assertFalse(pool.is_closing())
            await pool.close()
            self.assertTrue(pool.is_closing())

        async with self.create_pool() as pool:
            self.assertFalse(pool.is_closing())
            pool.terminate()
            self.assertTrue(pool.is_closing())

    async def test_pool_handles_transaction_exit_in_asyncgen_1(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        locals_ = {}
        exec(textwrap.dedent('''\
            async def iterate(con):
                async with con.transaction():
                    for record in await con.fetch("SELECT 1"):
                        yield record
        '''), globals(), locals_)
        iterate = locals_['iterate']

        class MyException(Exception):
            pass

        with self.assertRaises(MyException):
            async with pool.acquire() as con:
                async for _ in iterate(con):  # noqa
                    raise MyException()

    async def test_pool_handles_transaction_exit_in_asyncgen_2(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        locals_ = {}
        exec(textwrap.dedent('''\
            async def iterate(con):
                async with con.transaction():
                    for record in await con.fetch("SELECT 1"):
                        yield record
        '''), globals(), locals_)
        iterate = locals_['iterate']

        class MyException(Exception):
            pass

        with self.assertRaises(MyException):
            async with pool.acquire() as con:
                iterator = iterate(con)
                async for _ in iterator:  # noqa
                    raise MyException()

            del iterator

    async def test_pool_handles_asyncgen_finalization(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        locals_ = {}
        exec(textwrap.dedent('''\
            async def iterate(con):
                for record in await con.fetch("SELECT 1"):
                    yield record
        '''), globals(), locals_)
        iterate = locals_['iterate']

        class MyException(Exception):
            pass

        with self.assertRaises(MyException):
            async with pool.acquire() as con:
                async with con.transaction():
                    async for _ in iterate(con):  # noqa
                        raise MyException()

    async def test_pool_close_waits_for_release(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        flag = self.loop.create_future()
        conn_released = False

        async def worker():
            nonlocal conn_released

            async with pool.acquire() as connection:
                async with connection.transaction():
                    flag.set_result(True)
                    await asyncio.sleep(0.1)

            conn_released = True

        self.loop.create_task(worker())

        await flag
        await pool.close()
        self.assertTrue(conn_released)

    async def test_pool_close_timeout(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        flag = self.loop.create_future()

        async def worker():
            async with pool.acquire():
                flag.set_result(True)
                await asyncio.sleep(0.5)

        task = self.loop.create_task(worker())

        with self.assertRaises(asyncio.TimeoutError):
            await flag
            await asyncio.wait_for(pool.close(), timeout=0.1)

        await task

    async def test_pool_expire_connections(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        con = await pool.acquire()
        try:
            await pool.expire_connections()
        finally:
            await pool.release(con)

        self.assertIsNone(pool._holders[0]._con)
        await pool.close()

    async def test_pool_set_connection_args(self):
        pool = await self.create_pool(database='postgres',
                                      init_size=1, min_size=1, max_size=1)

        # Test that connection is expired on release.
        con = await pool.acquire()
        connspec = self.get_connection_spec()
        try:
            connspec['server_settings']['application_name'] = \
                'set_conn_args_test'
        except KeyError:
            connspec['server_settings'] = {
                'application_name': 'set_conn_args_test'
            }

        pool.set_connect_args(**connspec)
        await pool.expire_connections()
        await pool.release(con)

        con = await pool.acquire()
        self.assertEqual(con.get_settings().application_name,
                         'set_conn_args_test')
        await pool.release(con)

        # Test that connection is expired before acquire.
        connspec = self.get_connection_spec()
        try:
            connspec['server_settings']['application_name'] = \
                'set_conn_args_test'
        except KeyError:
            connspec['server_settings'] = {
                'application_name': 'set_conn_args_test_2'
            }

        pool.set_connect_args(**connspec)
        await pool.expire_connections()

        con = await pool.acquire()
        self.assertEqual(con.get_settings().application_name,
                         'set_conn_args_test_2')
        await pool.release(con)
        await pool.close()

    async def test_pool_init_race(self):
        pool = self.create_pool(
            database='postgres',
            init_size=1,
            min_size=1,
            max_size=1,
        )

        t1 = asyncio.ensure_future(pool)
        t2 = asyncio.ensure_future(pool)

        await t1
        with self.assertRaisesRegex(
                asyncpg.InterfaceError,
                r'pool is being initialized in another task'):
            await t2

        await pool.close()

    async def test_pool_init_and_use_race(self):
        pool = self.create_pool(
            database='postgres',
            init_size=1,
            min_size=1,
            max_size=1,
        )

        pool_task = asyncio.ensure_future(pool)
        await asyncio.sleep(0)

        with self.assertRaisesRegex(
                asyncpg.InterfaceError,
                r'being initialized, but not yet ready'):

            await pool.fetchval('SELECT 1')

        await pool_task
        await pool.close()

    async def test_pool_remote_close(self):
        pool = await self.create_pool(init_size=1, min_size=1, max_size=1)
        backend_pid_fut = self.loop.create_future()

        async def worker():
            async with pool.acquire() as conn:
                pool_backend_pid = await conn.fetchval(
                    'SELECT pg_backend_pid()')
                backend_pid_fut.set_result(pool_backend_pid)
                await asyncio.sleep(0.2)

        task = self.loop.create_task(worker())
        try:
            conn = await self.connect()
            backend_pid = await backend_pid_fut
            await conn.execute('SELECT pg_terminate_backend($1)', backend_pid)
        finally:
            await conn.close()

        await task

        # Check that connection_lost has released the pool holder.
        conn = await pool.acquire(timeout=POOL_NOMINAL_TIMEOUT)
        await pool.release(conn)

    async def test_pool_release_after_protocol_abort(self):
        pool = await self.create_pool(init_size=1, min_size=0, max_size=1)

        conn = await pool.acquire()
        raw_conn = conn._con
        holder = conn._holder
        terminated = asyncio.Event()
        conn.add_termination_listener(lambda _: terminated.set())
        self.assertEqual(await conn.fetchval('SELECT 1'), 1)
        stmt = next(iter(raw_conn._stmt_cache.iter_statements()))

        raw_conn._protocol.abort()

        await pool.release(conn)

        # Releasing an aborted connection must finish connection cleanup.
        await asyncio.wait_for(terminated.wait(), timeout=1.0)
        self.assertTrue(stmt.closed)
        self.assertEqual(len(raw_conn._stmt_cache), 0)
        self.assertIsNone(holder._con)
        self.assertIsNone(holder._in_use)
        self.assertIsNone(conn._con)

        # Repeated release must not return the holder to the queue twice.
        await pool.release(conn)
        self.assertEqual(pool._queue.qsize(), 1)

        # The holder must reconnect and support queries after the abort.
        conn2 = await pool.acquire(timeout=1.0)
        self.assertIsNot(conn2._con, raw_conn)
        self.assertEqual(await conn2.fetchval('SELECT 1'), 1)
        await pool.release(conn2)
        await pool.close()


@unittest.skipIf(os.environ.get('PGHOST'), 'unmanaged cluster')
class TestPoolReconnectWithTargetSessionAttrs(tb.ClusterTestCase):

    @classmethod
    def setup_cluster(cls):
        cls.cluster = cls.new_cluster(pg_cluster.TempCluster)
        cls.start_cluster(cls.cluster)

    async def simulate_cluster_recovery_mode(self):
        port = self.cluster.get_connection_spec()['port']
        await self.loop.run_in_executor(
            None,
            lambda: self.cluster.stop()
        )

        # Simulate recovery mode
        (pathlib.Path(self.cluster._data_dir) / 'standby.signal').touch()

        await self.loop.run_in_executor(
            None,
            lambda: self.cluster.start(
                port=port,
                server_settings=self.get_server_settings(),
            )
        )

    async def test_full_reconnect_on_node_change_role(self):
        if self.cluster.get_pg_version() < (12, 0):
            self.skipTest("PostgreSQL < 12 cannot support standby.signal")
            return

        pool = await self.create_pool(
            init_size=1,
            min_size=1,
            max_size=1,
            target_session_attrs='primary'
        )

        # Force a new connection to be created
        await pool.fetchval('SELECT 1')

        logs = []

        class CaptureLogs(logging.Handler):
            def emit(self, record):
                logs.append(record)

        # Maintenance may race foreground acquisition, so retries are
        # optional. Capture their expected warnings through pool shutdown.
        with mock.patch.object(pg_pool.logger, 'handlers', [CaptureLogs()]), \
                mock.patch.object(pg_pool.logger, 'propagate', False):
            try:
                await self.simulate_cluster_recovery_mode()

                # current pool connection info cache is expired,
                # but we don't know it yet
                with self.assertRaises(
                        asyncpg.TargetServerAttributeNotMatched) as cm:
                    await pool.execute('SELECT 1')

                self.assertEqual(
                    cm.exception.args[0],
                    "None of the hosts match the target attribute requirement "
                    "<SessionAttribute.primary: 'primary'>"
                )

                # force reconnect
                with self.assertRaises(
                        asyncpg.TargetServerAttributeNotMatched) as cm:
                    await pool.execute('SELECT 1')

                self.assertEqual(
                    cm.exception.args[0],
                    "None of the hosts match the target attribute requirement "
                    "<SessionAttribute.primary: 'primary'>"
                )
            finally:
                await pool.close()

        for record in logs:
            self.assertEqual(record.levelno, logging.WARNING)
            self.assertEqual(record.getMessage(),
                             'Failed to restore the pool connection floor; '
                             'retrying')
            self.assertIsNotNone(record.exc_info)
            self.assertIsInstance(record.exc_info[1], (
                OSError,
                asyncpg.CannotConnectNowError,
                asyncpg.TargetServerAttributeNotMatched,
            ))


@unittest.skipIf(os.environ.get('PGHOST'), 'using remote cluster for testing')
class TestHotStandby(tb.HotStandbyTestCase):
    def create_pool(self, **kwargs):
        conn_spec = self.standby_cluster.get_connection_spec()
        conn_spec.update(kwargs)
        return pg_pool.create_pool(loop=self.loop, **conn_spec)

    async def test_standby_pool_01(self):
        for n in {1, 3, 5, 10, 20, 100}:
            with self.subTest(tasksnum=n):
                pool = await self.create_pool(
                    database='postgres', user='postgres',
                    init_size=5, min_size=0, max_size=10)

                async def worker():
                    con = await pool.acquire()
                    self.assertEqual(await con.fetchval('SELECT 1'), 1)
                    await pool.release(con)

                tasks = [worker() for _ in range(n)]
                await asyncio.gather(*tasks)
                await pool.close()

    async def test_standby_cursors(self):
        con = await self.standby_cluster.connect(
            database='postgres', user='postgres', loop=self.loop)

        try:
            async with con.transaction():
                cursor = await con.cursor('SELECT 1')
                self.assertEqual(await cursor.fetchrow(), (1,))
        finally:
            await con.close()


class TestPoolConnectionHolder(tb.TestCase):

    async def test_acquire_terminates_expired_connection(self):
        # An expired (older-generation) connection must be terminated
        # synchronously when its holder is re-acquired.  Closing it in
        # a detached task could outlive the event loop and leave the
        # connection open (cf. #1380, which fixed the same pattern for
        # rejected target_session_attrs candidates).
        loop = asyncio.get_running_loop()

        async def blocking_close(*args, **kwargs):
            await asyncio.sleep(3600)

        old_con = mock.Mock()
        old_con.is_closed = mock.Mock(return_value=False)
        old_con.close = mock.AsyncMock(side_effect=blocking_close)
        old_con.terminate = mock.Mock()

        new_con = mock.Mock()
        new_con.is_closed = mock.Mock(return_value=False)

        pool = mock.Mock()
        pool._generation = 1
        pool._loop = loop
        pool.is_closing = mock.Mock(return_value=False)
        pool._get_new_connection = mock.AsyncMock(return_value=new_con)
        pool._schedule_min_size_maintenance = mock.Mock()

        holder = pg_pool.PoolConnectionHolder(
            pool, max_queries=1000, setup=None, max_inactive_time=0)
        holder._con = old_con
        holder._generation = 0  # stale: pool is at generation 1

        tasks_before = set(asyncio.all_tasks())
        try:
            proxy = await holder.acquire()
        finally:
            # Do not leave a detached close() task behind if the
            # behaviour regresses: it would sleep for an hour.
            for task in set(asyncio.all_tasks()) - tasks_before:
                if task is not asyncio.current_task():
                    task.cancel()

        self.assertIs(holder._con, new_con)
        self.assertIs(proxy._con, new_con)
        old_con.terminate.assert_called_once_with()
        old_con.close.assert_not_called()
        new_tasks = [t for t in set(asyncio.all_tasks()) - tasks_before
                     if t is not asyncio.current_task()]
        self.assertEqual(new_tasks, [])
