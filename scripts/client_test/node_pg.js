const { Client } = require("pg");
(async () => {
  let f = 0;
  const c = new Client({
    host: "127.0.0.1",
    port: +process.argv[2],
    user: "admin",
    password: "adminpw",
    database: "app",
  });
  await c.connect();
  const st = async (n, fn, w) => {
    try {
      const r = await fn();
      if (w !== undefined && JSON.stringify(r) !== JSON.stringify(w)) {
        f++;
        console.log("  node:", n, "BAD", JSON.stringify(r));
      }
    } catch (e) {
      f++;
      console.log("  node:", n, e.code, e.message.slice(0, 150));
    }
  };
  await st("ddl", () => c.query("CREATE TABLE t_node (id INT PRIMARY KEY, s TEXT, f FLOAT, b BOOLEAN)"));
  await st(
    "insert",
    async () => (await c.query("INSERT INTO t_node VALUES ($1,$2,$3,$4)", [1, "x", 2.5, true])).rowCount,
    1,
  );
  await st("select", async () => (await c.query("SELECT * FROM t_node WHERE id=$1", [1])).rows, [
    { id: 1, s: "x", f: 2.5, b: true },
  ]);
  await st(
    "error code",
    async () => {
      try {
        await c.query("INSERT INTO t_node (id) VALUES ($1)", [1]);
      } catch (e) {
        return e.code;
      }
    },
    "23505",
  );
  await st("usable after error", async () => (await c.query("SELECT $1::text AS a", ["z"])).rows, [
    { a: "z" },
  ]);
  await st(
    "returning",
    async () => (await c.query("INSERT INTO t_node (id) VALUES ($1) RETURNING id", [5])).rows,
    [{ id: 5 }],
  );
  console.log("node:", f ? f + " failed" : "ALL OK");
  await c.end();
  process.exit(f ? 1 : 0);
})().catch((e) => {
  console.log("node: FATAL", e.message);
  process.exit(1);
});
setTimeout(() => {
  console.log("node: TIMEOUT");
  process.exit(1);
}, 15000).unref();
