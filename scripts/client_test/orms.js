const port = +process.argv[2];
const c = { host: "127.0.0.1", port, user: "admin", password: "adminpw", database: "db_node" };
const as = require("assert");
let failed = 0;
const t = async (n, f) => {
  try {
    await f();
  } catch (e) {
    failed++;
    console.log(
      "  " + n,
      String(e.message || e).slice(0, 300),
      (e.sql || e.query || (e.parent && e.parent.sql) || "").slice(0, 600),
    );
  }
};
(async () => {
  const { Sequelize, DataTypes, Op } = require("sequelize");
  const s = new Sequelize("db_node", "admin", "adminpw", {
    host: c.host,
    port,
    dialect: "postgres",
    logging: false,
  });
  const U = s.define("squser", {
    name: { type: DataTypes.STRING, unique: true },
    age: DataTypes.INTEGER,
    meta: DataTypes.JSONB,
    on: { type: DataTypes.BOOLEAN, defaultValue: true },
  });
  const P = s.define("sqpost", { title: DataTypes.TEXT, score: DataTypes.DOUBLE });
  U.hasMany(P);
  P.belongsTo(U);
  await t("sequelize sync", () => s.sync());
  await t("sequelize sync again", () => s.sync());
  await t("sequelize alter", () => s.sync({ alter: true }));
  await t("sequelize use", async () => {
    const u = await U.create(
      { name: "a", age: 3, meta: { x: 1 }, sqposts: [{ title: "p", score: 1.5 }] },
      { include: [P] },
    );
    as(u.id);
    const g = await U.findOne({ where: { name: "a" }, include: P });
    as.equal(g.sqposts.length, 1);
    as.deepEqual(g.meta, { x: 1 });
    as(g.createdAt instanceof Date);
    await U.bulkCreate([
      { name: "b", age: 1 },
      { name: "c", age: 9 },
    ]);
    as.equal(await U.count({ where: { age: { [Op.gt]: 2 } } }), 2);
    await u.update({ age: 4 });
    await U.increment("age", { by: 2, where: { name: "a" } });
    await u.reload();
    as.equal(u.age, 6);
    await U.upsert({ name: "b", age: 7 });
    const r = await U.findAndCountAll({ limit: 2, order: [["age", "DESC"]] });
    as.equal(r.count, 3);
    await s.transaction(async (tr) => {
      await U.create({ name: "d" }, { transaction: tr });
    });
    await as.rejects(
      s.transaction(async (tr) => {
        await U.create({ name: "e" }, { transaction: tr });
        throw Error("x");
      }),
    );
    as.equal(await U.count(), 4);
    await as.rejects(U.create({ name: "d" }), { name: "SequelizeUniqueConstraintError" });
    await u.destroy({});
  });
  await t("sequelize describe", async () => {
    const d = await s.getQueryInterface().describeTable("squsers");
    as(d.id.primaryKey && d.name);
    await s.getQueryInterface().showAllTables();
    await s.getQueryInterface().showIndex("squsers");
  });
  await s.close();
  require("reflect-metadata");
  const { DataSource, EntitySchema } = require("typeorm");
  const A = new EntitySchema({
    name: "Author",
    columns: {
      id: { type: Number, primary: true, generated: true },
      name: { type: String, length: 30, unique: true },
      born: { type: "timestamptz", createDate: true },
      n: { type: "int", nullable: true },
    },
    relations: { books: { type: "one-to-many", target: "Bk", inverseSide: "author", cascade: true } },
  });
  const B = new EntitySchema({
    name: "Bk",
    columns: {
      id: { type: Number, primary: true, generated: true },
      title: { type: "text" },
      j: { type: "jsonb", nullable: true },
    },
    relations: {
      author: {
        type: "many-to-one",
        target: "Author",
        inverseSide: "books",
        onDelete: "CASCADE",
        joinColumn: true,
      },
    },
  });
  const o = {
    type: "postgres",
    host: c.host,
    port,
    username: "admin",
    password: "adminpw",
    database: "db_node",
    entities: [A, B],
    synchronize: true,
    logging: false,
  };
  let ds = new DataSource(o);
  await t("typeorm sync", () => ds.initialize());
  await t("typeorm sync again", async () => {
    await ds.destroy();
    ds = new DataSource(o);
    await ds.initialize();
  });
  await t("typeorm use", async () => {
    const r = ds.getRepository("Author");
    const a = await r.save({ name: "x", books: [{ title: "t", j: { q: 1 } }] });
    as(a.id);
    const g = await r.find({ relations: { books: true }, take: 5 });
    as.equal(g[0].books[0].j.q, 1);
    as(g[0].born instanceof Date);
    await ds.transaction(async (m) => {
      await m.save("Author", { name: "y" });
    });
    const q = await r
      .createQueryBuilder("a")
      .leftJoin("a.books", "b")
      .select("a.name", "name")
      .addSelect("COUNT(b.id)", "n")
      .groupBy("a.name")
      .orderBy("a.name")
      .getRawMany();
    as.deepEqual(q, [
      { name: "x", n: "1" },
      { name: "y", n: "0" },
    ]);
    await r.delete({ name: "x" });
    as.equal(await ds.getRepository("Bk").count(), 0);
  });
  if (ds.isInitialized) await ds.destroy();
  const k = require("knex")({ client: "pg", connection: c });
  await t("knex", async () => {
    await k.schema.createTable("kt", (b) => {
      b.increments();
      b.string("a", 20).notNullable().index();
      b.timestamps(true, true);
      b.integer("u").unsigned().references("squsers.id").onDelete("SET NULL");
      b.boolean("f").defaultTo(false);
    });
    as(await k.schema.hasTable("kt"));
    as(await k.schema.hasColumn("kt", "a"));
    const [r] = await k("kt")
      .insert([{ a: "1" }, { a: "2" }])
      .returning(["id"]);
    as.equal(r.id, 1);
    await k("kt").insert({ id: 1, a: "z" }).onConflict("id").merge();
    as.equal((await k("kt").where({ id: 1 }).first()).a, "z");
    await k.transaction(async (x) => {
      await x("kt").where("a", "2").del();
    });
    await k.schema.alterTable("kt", (b) => {
      b.text("q");
      b.dropColumn("f");
      b.renameColumn("a", "aa");
    });
    await k("kt").columnInfo();
    await k.schema.dropTable("kt");
  });
  await k.destroy();
  console.log("node ORMs:", failed, "failed");
  process.exit(failed ? 1 : 0);
})();
