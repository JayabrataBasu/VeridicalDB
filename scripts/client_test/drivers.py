"""Uses a server through one Python driver, or SQLAlchemy: drivers.py NAME PORT."""
import sys, datetime, traceback, asyncio
which, port = (sys.argv[1], int(sys.argv[2]))
fails = 0

def step(name, fn):
    global fails
    try:
        r = fn()
        if r is not None and r is not True:
            print(f'  {which}: {name}: BAD {r!r}')
            fails += 1
    except Exception as e:
        print(f'  {which}: {name}: {type(e).__name__}: {str(e).splitlines()[0][:170]}')
        fails += 1
kw = dict(host='127.0.0.1', port=port, user='admin', password='adminpw')
T = 't_' + which
if which in ('psycopg', 'psycopg2', 'pg8000'):
    import importlib
    m = importlib.import_module('pg8000.dbapi' if which == 'pg8000' else which)
    dbk = 'database' if which == 'pg8000' else 'dbname'
    con = lambda: m.connect(**{dbk: 'app'}, **kw)
    c = con()
    cur = c.cursor()

    def ddl():
        cur.execute(f'CREATE TABLE {T} (id INT PRIMARY KEY, n BIGINT, f FLOAT, s TEXT, b BOOLEAN, d DATE, ts TIMESTAMP, j JSON)')
        c.commit()
    step('ddl', ddl)
    row = (1, 2 ** 40, 2.5, "it's \\ ünï", True, datetime.date(2026, 1, 2), datetime.datetime(2026, 1, 2, 3, 4, 5))

    def ins():
        cur.execute(f'INSERT INTO {T} (id,n,f,s,b,d,ts) VALUES (%s,%s,%s,%s,%s,%s,%s)', row)
        if cur.rowcount != 1:
            return ('rowcount', cur.rowcount)
        c.commit()
    step('insert', ins)

    def seen():
        c2 = con()
        k = c2.cursor()
        k.execute(f'SELECT id,n,f,s,b,d,ts FROM {T}')
        r = [tuple(x) for x in k.fetchall()]
        c2.close()
        return True if r == [row] else r
    step('visible after commit, right types', seen)

    def rb():
        cur.execute(f'INSERT INTO {T} (id) VALUES (%s)', (2,))
        c.rollback()
        cur.execute(f'SELECT COUNT(*) FROM {T}')
        r = cur.fetchone()[0]
        c.commit()
        return True if r == 1 else r
    step('rollback', rb)

    def copy():
        if which != 'psycopg':
            return
        with cur.copy(f'COPY {T} (id, s) FROM STDIN') as k:
            k.write_row((900, 'tab\there'))
        with cur.copy(f"COPY (SELECT s FROM {T} WHERE id = 900) TO STDOUT (FORMAT csv)") as k:
            r = b''.join(bytes(x) for x in k)
        c.rollback()
        return True if r == b'tab\there\n' else r
    step('copy', copy)

    def dup():
        try:
            cur.execute(f'INSERT INTO {T} (id) VALUES (%s)', (1,))
        except m.Error as e:
            code = getattr(e, 'sqlstate', None) or getattr(e, 'pgcode', None) or (e.args[0].get('C') if isinstance(e.args[0], dict) else None)
            try:
                cur.execute('SELECT 1')
                st = 'no failed state'
            except m.Error:
                st = 'ok'
            c.rollback()
            return True if (code, st) == ('23505', 'ok') else (code, st)
        return 'no error'
    step('unique violation', dup)

    def many():
        cur.executemany(f'INSERT INTO {T} (id,s) VALUES (%s,%s)', [(i, str(i)) for i in range(10, 200)])
        c.commit()
        cur.execute(f'SELECT COUNT(*) FROM {T} WHERE id >= %s AND s <> %s', (10, 'x'))
        r = cur.fetchone()[0]
        return True if r == 190 else r
    step('executemany', many)

    def upd():
        cur.execute(f'UPDATE {T} SET s=%s WHERE id<%s', (None, 20))
        r = cur.rowcount
        c.commit()
        return True if r == 11 else r
    step('update count', upd)

    def lim():
        cur.execute(f'SELECT id FROM {T} ORDER BY id LIMIT %s OFFSET %s', (2, 1))
        r = [x[0] for x in cur.fetchall()]
        return True if r == [10, 11] else r
    step('limit params', lim)
elif which == 'asyncpg':
    import asyncpg

    async def main():
        global fails
        c = await asyncpg.connect(database='app', **kw)

        async def st(n, co, want=None):
            global fails
            try:
                r = await co
                if want is not None and r != want:
                    print(f'  asyncpg: {n}: BAD {r!r}')
                    fails += 1
            except Exception as e:
                print(f'  asyncpg: {n}: {type(e).__name__}: {str(e)[:170]}')
                fails += 1
        await st('ddl', c.execute(f'CREATE TABLE {T} (id INT PRIMARY KEY, s TEXT, f FLOAT, d DATE, ts TIMESTAMP, b BOOLEAN, n BIGINT)'))
        row = (1, 'x', 2.5, datetime.date(2026, 1, 2), datetime.datetime(2026, 1, 2, 3, 4, 5, 120000), True, 2 ** 40)
        await st('insert', c.execute(f'INSERT INTO {T} (id,s,f,d,ts,b,n) VALUES ($1,$2,$3,$4,$5,$6,$7)', *row), 'INSERT 0 1')

        async def sel():
            return tuple(await c.fetchrow(f'SELECT * FROM {T} WHERE id=$1', 1))
        await st('select', sel(), row)

        async def tx():
            async with c.transaction():
                await c.execute(f'INSERT INTO {T} (id) VALUES ($1)', 2)
            return await c.fetchval(f'SELECT COUNT(*) FROM {T}')
        await st('transaction', tx(), 2)
        await c.close()
    try:
        asyncio.run(asyncio.wait_for(main(), 20))
    except Exception as e:
        print('  asyncpg:', type(e).__name__, e)
        fails += 1
else:
    from sqlalchemy import create_engine, String, ForeignKey, select, func, inspect
    from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, Session, relationship
    drv = which.split('_')[1]
    e = create_engine(f'postgresql+{drv}://admin:adminpw@127.0.0.1:{port}/app')

    class B(DeclarativeBase):
        pass

    class A(B):
        __tablename__ = 'author_' + drv
        id: Mapped[int] = mapped_column(primary_key=True)
        name: Mapped[str] = mapped_column(String(50))
        born: Mapped[datetime.date | None]
        books: Mapped[list['K']] = relationship(back_populates='author')

    class K(B):
        __tablename__ = 'book_' + drv
        id: Mapped[int] = mapped_column(primary_key=True)
        title: Mapped[str]
        price: Mapped[float]
        aid: Mapped[int] = mapped_column(ForeignKey(f'author_{drv}.id'))
        author: Mapped[A] = relationship(back_populates='books')
    step('connect', lambda: e.connect().close())
    step('create_all', lambda: B.metadata.create_all(e))
    step('create_all again', lambda: B.metadata.create_all(e))

    def add():
        with Session(e) as s:
            s.add(A(name='Ann', born=datetime.date(1980, 1, 1), books=[K(title='x', price=1.5), K(title='y', price=2)]))
            s.commit()
    step('orm add with generated ids', add)

    def q():
        with Session(e) as s:
            r = s.execute(select(A.name, func.count(K.id), func.sum(K.price)).join(K, K.aid == A.id).group_by(A.name)).all()
            a = s.scalars(select(A).where(A.name == 'Ann')).one()
            return True if [tuple(x) for x in r] == [('Ann', 2, 3.5)] and len(a.books) == 2 and (a.born.year == 1980) else r
    step('orm query', q)
    step('reflect tables', lambda: True if 'author_' + drv in inspect(e).get_table_names() else inspect(e).get_table_names())
    step('reflect columns', lambda: True if [c['name'] for c in inspect(e).get_columns('book_' + drv)] == ['id', 'title', 'price', 'aid'] else 'wrong')
print(f"{which}: {('ALL OK' if not fails else str(fails) + ' failed')}")
sys.exit(fails > 0)
