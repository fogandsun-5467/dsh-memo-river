/**
 * src/store.ts — 工作区级知识库（`node:sqlite`，零依赖）。
 *
 * DESIGN.md §9：表为 VCP schema 子集，DDL 逐字取自 VCPToolBox（见 src/schema.ts）。
 * 全部派生资产（图 / CSR / provenance）由原生 rebuildMemoArtifact 从库重建，
 * **不单独持久化为真相**——本模块只负责基座表。
 */
import { DatabaseSync } from 'node:sqlite'
import { SCHEMA_STATEMENTS } from './schema.js'
import { LOCAL_SCHEMA_STATEMENTS } from './schema-local.js'

export interface TagRow {
  id: number
  name: string
  vector: Float32Array | null
}

/** 一行取代关系（`memo_supersessions`）。`newFileId=null` = 已废止（无继任篇）。 */
export interface SupersessionRow {
  oldFileId: number
  newFileId: number | null
  reason: string | null
  markedAt: number
  markedBy: string
}

export interface ChunkRow {
  id: number
  file_id: number
  chunk_index: number
  content: string
  vector: Float32Array | null
}

export interface FileRow {
  id: number
  path: string
  diary_name: string
  checksum: string
  mtime: number
  size: number
  updated_at: number | null
}

/** BLOB → Float32Array（node:sqlite 给 Uint8Array，better-sqlite3 给 Buffer，两者都吃）。 */
export function blobToVector(blob: unknown): Float32Array | null {
  if (blob === null || blob === undefined) return null
  if (blob instanceof Uint8Array) {
    // 复制一份，避免对同一 ArrayBuffer 的对齐/长度假设。
    const copy = new Uint8Array(blob.byteLength)
    copy.set(blob)
    return new Float32Array(copy.buffer, 0, Math.floor(copy.byteLength / 4))
  }
  return null
}

/** Float32Array → BLOB（小端，与 VCP 写入一致）。 */
export function vectorToBlob(vec: Float32Array): Uint8Array {
  return new Uint8Array(vec.buffer, vec.byteOffset, vec.byteLength)
}

export class KnowledgeStore {
  readonly db: DatabaseSync
  private closed = false

  constructor(readonly dbPath: string) {
    this.db = new DatabaseSync(dbPath)
    this.db.exec('PRAGMA journal_mode = WAL')
    this.db.exec('PRAGMA foreign_keys = ON')
    this.db.exec('PRAGMA busy_timeout = 5000')
    // node26 下 node:sqlite .all() 走 mmap 读页，与 rust keepalive 连接并发写/截断 WAL 时
    // 页被回收 → BUS_ADRERR（SIGBUS）。mmap_size=0 强制走 read() 拷贝路径，绕开 mmaps。
    this.db.exec('PRAGMA mmap_size = 0')
    // 幂等建表：参考 DDL 全部为 CREATE ...（IF NOT EXISTS 由本处兜底判定）
    for (const stmt of SCHEMA_STATEMENTS) {
      try {
        this.db.exec(stmt)
      } catch (e) {
        if (!/already exists/i.test(String(e))) throw e
      }
    }
    /* 插件自有 DDL（G3 记忆取代关系）——与逐字镜像上游的 SCHEMA_STATEMENTS **分开**，
     * 理由见 src/schema-local.ts 文件头（gen-schema.mjs 重跑会整份覆盖 schema.ts）。 */
    for (const stmt of LOCAL_SCHEMA_STATEMENTS) {
      try {
        this.db.exec(stmt)
      } catch (e) {
        if (!/already exists/i.test(String(e))) throw e
      }
    }
  }

  close(): void {
    if (this.closed) return
    this.closed = true
    try {
      this.db.close()
    } catch {
      /* 关闭失败静默 */
    }
  }

  /** 关闭前强制落盘：把 WAL 全量合并回主库并截断（TRUNCATE）。
   *  为什么必须做：丢行事故丢的是「已提交但还在 -wal 里」的行——重启这个动作本身
   *  会从另一个连接视角把 -wal 重置，未落到主文件的行就没了。写完立刻 checkpoint
   *  才是把数据钉在盘上。返回一行诊断（busy/log/checkpointed 帧数）。 */
  checkpoint(): string {
    this.#guardCheck()
    const rows = this.db.prepare('PRAGMA wal_checkpoint(TRUNCATE)').all() as Array<Record<string, unknown>>
    return JSON.stringify(rows[0] ?? {})
  }

  /* ────────────── SIGBUS 安全闸（2026-09-28 崩因修复） ──────────────
   *
   * 崩因：node 内嵌 sqlite 与 rust-vexus-lite 内嵌 rusqlite 是两份独立编译的 sqlite
   * 实例，各持独立进程全局态——POSIX fcntl 锁按进程计，同进程内两份库互相看不见对方
   * 的锁。WAL 的 wal-index（-shm 文件，无条件 mmap，不受 mmap_size 控制）被两侧并发
   * 读写 → node 侧 .all() 拿过期 wal-index 读到越界地址 → BUS_ADRERR（SIGBUS）。
   * 复现：/tmp/sigbus-repro2.mjs（node 主线程读写 × rust AsyncTask 线程池，双侧真实写）。
   *
   * 闸门：WorkspaceRuntime 安装 accessGuard——rust AsyncTask 在飞（nativeBusy>0）时，
   * store 任何方法调用立即抛错（把崩溃变成可归因的异常）。正常路径不会被绊到：
   * 所有流程经 workspace.withDb 串行化，native 窗口内主线程不做 store 访问。 */

  private accessGuard: (() => void) | null = null

  /** 安装/卸载访问闸（workspace 构造时安装；check 抛错=拒绝访问）。幂等。 */
  setAccessGuard(check: (() => void) | null): void {
    this.accessGuard = check
  }

  /** 原生 SQL 通道：历史直连 `store.db.prepare(...)` 的调用点（合并/清理）改走这里，
   * 与其余方法吃同一道闸。 */
  exec(sql: string): void {
    this.#guardCheck()
    this.db.exec(sql)
  }

  /** 原生 SQL 通道（带参 run）。 */
  run(sql: string, ...params: unknown[]): { changes: number; lastInsertRowid: number | bigint } {
    this.#guardCheck()
    const r = this.db.prepare(sql).run(...(params as [])) as unknown as {
      changes: number
      lastInsertRowid: number | bigint
    }
    return { changes: Number(r.changes), lastInsertRowid: r.lastInsertRowid }
  }

  /** 原生 SQL 通道（泛型 SELECT，全部行）。 */
  allRows(sql: string, ...params: unknown[]): Array<Record<string, unknown>> {
    this.#guardCheck()
    const stmt = this.db.prepare(sql)
    const rows = (params.length > 0 ? stmt.all(...(params as [])) : stmt.all()) as unknown as Array<Record<string, unknown>>
    return rows
  }

  #guardCheck(): void {
    if (this.accessGuard) this.accessGuard()
  }

  /** 把原型上全部公有方法包上闸检查（实例级遮蔽）。close() 不设闸——关停路径不吃异常。 */
  static installGuard(store: KnowledgeStore, check: () => void): void {
    store.setAccessGuard(check)
    const proto = KnowledgeStore.prototype as unknown as Record<string, unknown>
    for (const name of Object.getOwnPropertyNames(proto)) {
      if (name === 'constructor' || name === 'close' || name === 'setAccessGuard') continue
      const desc = Object.getOwnPropertyDescriptor(proto, name)
      if (!desc || typeof desc.value !== 'function') continue
      const orig = desc.value as (this: KnowledgeStore, ...a: unknown[]) => unknown
      Object.defineProperty(store, name, {
        value(this: KnowledgeStore, ...args: unknown[]) {
          this.#guardCheck()
          return orig.call(this, ...args)
        },
        writable: true,
        enumerable: false,
        configurable: true,
      })
    }
  }

  /* ────────────── 读 ────────────── */

  files(diaryName?: string): FileRow[] {
    const sql = diaryName
      ? 'SELECT id, path, diary_name, checksum, mtime, size, updated_at FROM files WHERE diary_name = ? ORDER BY id'
      : 'SELECT id, path, diary_name, checksum, mtime, size, updated_at FROM files ORDER BY id'
    const stmt = this.db.prepare(sql)
    const rows = (diaryName ? stmt.all(diaryName) : stmt.all()) as unknown as FileRow[]
    return rows.map((r) => ({ ...r, id: Number(r.id) }))
  }

  chunks(diaryName?: string): ChunkRow[] {
    const sql = diaryName
      ? `SELECT c.id, c.file_id, c.chunk_index, c.content, c.vector
         FROM chunks c JOIN files f ON f.id = c.file_id
         WHERE f.diary_name = ? ORDER BY c.id`
      : 'SELECT id, file_id, chunk_index, content, vector FROM chunks ORDER BY id'
    const stmt = this.db.prepare(sql)
    const rows = (diaryName ? stmt.all(diaryName) : stmt.all()) as unknown as Array<Omit<ChunkRow, 'vector'> & { vector: unknown }>
    return rows.map((r) => ({
      id: Number(r.id),
      file_id: Number(r.file_id),
      chunk_index: Number(r.chunk_index),
      content: String(r.content),
      vector: blobToVector(r.vector),
    }))
  }

  tags(): TagRow[] {
    const rows = this.db.prepare('SELECT id, name, vector FROM tags ORDER BY id').all() as unknown as Array<{
      id: number
      name: string
      vector: unknown
    }>
    return rows.map((r) => ({ id: Number(r.id), name: String(r.name), vector: blobToVector(r.vector) }))
  }

  tagNameToId(): Map<string, number> {
    const rows = this.db.prepare('SELECT id, name FROM tags').all() as unknown as Array<{ id: number; name: string }>
    return new Map(rows.map((r) => [String(r.name), Number(r.id)]))
  }

  /** Tag 频次（跨篇数），按降序。DESIGN §7.4 词汇表 / §7.3 枢纽度体检。 */
  tagFrequency(): Array<{ id: number; name: string; count: number }> {
    const rows = this.db
      .prepare(
        `SELECT t.id AS id, t.name AS name, COUNT(DISTINCT ft.file_id) AS count
         FROM tags t LEFT JOIN file_tags ft ON ft.tag_id = t.id
         GROUP BY t.id ORDER BY count DESC, t.id ASC`,
      )
      .all() as unknown as Array<{ id: number; name: string; count: number }>
    return rows.map((r) => ({ id: Number(r.id), name: String(r.name), count: Number(r.count) }))
  }

  fileTags(fileId: number): Array<{ tag_id: number; name: string; position: number }> {
    const rows = this.db
      .prepare(
        `SELECT ft.tag_id AS tag_id, t.name AS name, ft.position AS position
         FROM file_tags ft JOIN tags t ON t.id = ft.tag_id
         WHERE ft.file_id = ? ORDER BY ft.position`,
      )
      .all(fileId) as unknown as Array<{ tag_id: number; name: string; position: number }>
    return rows.map((r) => ({ tag_id: Number(r.tag_id), name: String(r.name), position: Number(r.position) }))
  }

  /** chunk id → 所属 file 的 path / diary_name / 写入时间戳（注入块的「D<n>」标题与近因保底用）。 */
  chunkOwners(): Map<number, { fileId: number; path: string; diaryName: string; writtenAt: number | null }> {
    const rows = this.db
      .prepare(
        `SELECT c.id AS cid, f.id AS fid, f.path AS path, f.diary_name AS diary, f.updated_at AS updated
         FROM chunks c JOIN files f ON f.id = c.file_id`,
      )
      .all() as unknown as Array<{ cid: number; fid: number; path: string; diary: string; updated: number | null }>
    return new Map(
      rows.map((r) => [
        Number(r.cid),
        {
          fileId: Number(r.fid),
          path: String(r.path),
          diaryName: String(r.diary),
          writtenAt: r.updated == null ? null : Number(r.updated),
        },
      ]),
    )
  }

  /* ── 记忆取代关系（G3 语料有效性，2026-10-15）：插件自有表 memo_supersessions ──
   *
   * 语义边界（别和既有机制混）：
   *   · `memo_update` = 原地重写，旧内容消失 → 不存在过期条目；
   *   · `memo_merge` = 并入后归档退役（行级删除）→ 不存在过期条目；
   *   · **本表**处理第三种：新篇推翻了旧篇的**结论**，两篇都留着——旧篇的过程/教训仍有价值，
   *     但结论已不是当前事实。被动注入不该再把它当事实喂给模型（否则模型会基于一个已经
   *     不成立的世界做诊断），主动 memo_recall 则应当看得见全貌。
   *
   * `new_file_id IS NULL` = 已废止（无继任篇）。
   * 读取一律 JOIN files：源篇被归档删除后本表行会**悬挂**，JOIN 让它自动不可见
   *（不加外键的理由见 src/schema-local.ts）。 */

  /** 全量取代关系（old fileId → 行）。表极小（个位数到几十行），调用方按需缓存。 */
  supersessions(): Map<number, SupersessionRow> {
    const rows = this.db
      .prepare(
        `SELECT s.old_file_id AS o, s.new_file_id AS n, s.reason AS reason,
                s.marked_at AS at, s.marked_by AS by
         FROM memo_supersessions s JOIN files f ON f.id = s.old_file_id`,
      )
      .all() as unknown as Array<{ o: number; n: number | null; reason: string | null; at: number; by: string }>
    return new Map(
      rows.map((r) => [
        Number(r.o),
        {
          oldFileId: Number(r.o),
          newFileId: r.n == null ? null : Number(r.n),
          reason: r.reason == null ? null : String(r.reason),
          markedAt: Number(r.at),
          markedBy: String(r.by),
        },
      ]),
    )
  }

  /** 标记「`oldFileId` 的结论已被 `newFileId` 取代」（`newFileId=null` = 废止）。幂等 UPSERT。 */
  markSuperseded(input: {
    oldFileId: number
    newFileId: number | null
    reason?: string | null
    markedBy: string
    markedAt?: number
  }): void {
    this.db
      .prepare(
        `INSERT INTO memo_supersessions (old_file_id, new_file_id, reason, marked_at, marked_by)
         VALUES (?, ?, ?, ?, ?)
         ON CONFLICT(old_file_id) DO UPDATE SET
           new_file_id = excluded.new_file_id, reason = excluded.reason,
           marked_at = excluded.marked_at, marked_by = excluded.marked_by`,
      )
      .run(
        input.oldFileId,
        input.newFileId,
        input.reason ?? null,
        input.markedAt ?? Date.now(),
        input.markedBy,
      )
  }

  /** 解除标记；返回实际删除的行数（0 = 本来就没标记）。 */
  clearSupersession(oldFileId: number): number {
    const r = this.db.prepare('DELETE FROM memo_supersessions WHERE old_file_id = ?').run(oldFileId) as unknown as {
      changes?: number
    }
    return Number(r?.changes ?? 0)
  }

  /**
   * 清掉**源篇已不存在**的悬挂行；返回清理条数（归档退役路径顺手调用）。
   *
   * ⚠️ 只清 `old_file_id` 悬挂的那一类。**继任篇消失时绝不能清**：继任篇被 `memo_merge`
   * 归档退役后，旧篇的结论**仍然**是被取代的——清了它，那条过期结论就会重新作为当前事实
   * 被注入，方向正好反了（首版就是这么写的，被 acceptance-supersede S-1 抓出来）。
   * 继任篇消失的代价只是展示降级（`superseded-by-D?`），由 `filterSuperseded`/渲染端承担。
   */
  pruneSupersessions(): number {
    const r = this.db
      .prepare('DELETE FROM memo_supersessions WHERE old_file_id NOT IN (SELECT id FROM files)')
      .run() as unknown as { changes?: number }
    return Number(r?.changes ?? 0)
  }

  kvGet(key: string): string | null {
    const row = this.db.prepare('SELECT value FROM kv_store WHERE key = ?').get(key) as unknown as
      | { value: string | null }
      | undefined
    return row?.value ?? null
  }

  kvSet(key: string, value: string): void {
    this.db
      .prepare('INSERT INTO kv_store (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value')
      .run(key, value)
  }

  counts(): { tags: number; files: number; chunks: number; fileTags: number } {
    const one = (sql: string): number => Number((this.db.prepare(sql).get() as unknown as { n: number }).n)
    return {
      tags: one('SELECT COUNT(*) AS n FROM tags'),
      files: one('SELECT COUNT(*) AS n FROM files'),
      chunks: one('SELECT COUNT(*) AS n FROM chunks'),
      fileTags: one('SELECT COUNT(*) AS n FROM file_tags'),
    }
  }

  /* ────────────── 写（memo_write 用） ────────────── */

  /** 取或建 tag；返回 tag id（Tag 名稳定，`name` UNIQUE）。 */
  upsertTag(name: string, vector?: Float32Array | null): number {
    const existing = this.db.prepare('SELECT id FROM tags WHERE name = ?').get(name) as unknown as { id: number } | undefined
    if (existing) {
      const id = Number(existing.id)
      if (vector) this.db.prepare('UPDATE tags SET vector = ? WHERE id = ?').run(vectorToBlob(vector), id)
      return id
    }
    const info = this.db.prepare('INSERT INTO tags (name, vector) VALUES (?, ?)').run(name, vector ? vectorToBlob(vector) : null)
    return Number(info.lastInsertRowid)
  }

  /** 写一篇日记：files + chunks + file_tags（VCP schema）。返回 file_id / chunk_id。 */
  writeDiary(input: {
    path: string
    diaryName: string
    checksum: string
    mtime: number
    size: number
    content: string
    chunkVector: Float32Array | null
    tagIds: number[]
  }): { fileId: number; chunkId: number } {
    const now = Date.now()
    this.db
      .prepare(
        `INSERT INTO files (path, diary_name, checksum, mtime, size, updated_at)
         VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT(path) DO UPDATE SET diary_name = excluded.diary_name, checksum = excluded.checksum,
           mtime = excluded.mtime, size = excluded.size, updated_at = excluded.updated_at`,
      )
      .run(input.path, input.diaryName, input.checksum, input.mtime, input.size, now)
    const fileRow = this.db.prepare('SELECT id FROM files WHERE path = ?').get(input.path) as unknown as { id: number }
    const fileId = Number(fileRow.id)

    // 单 chunk（与参考语料一致：一篇日记一个 chunk）
    this.db.prepare('DELETE FROM chunks WHERE file_id = ?').run(fileId)
    const chunkInfo = this.db
      .prepare('INSERT INTO chunks (file_id, chunk_index, content, vector) VALUES (?, 0, ?, ?)')
      .run(fileId, input.content, input.chunkVector ? vectorToBlob(input.chunkVector) : null)
    const chunkId = Number(chunkInfo.lastInsertRowid)

    // 换装前先记下本篇**被换掉的** tag（RETURNING）——GC 只回收这批里已零引用的。
    const removedTags = this.db
      .prepare('DELETE FROM file_tags WHERE file_id = ? RETURNING tag_id')
      .all(fileId) as unknown as Array<{ tag_id: number }>
    input.tagIds.forEach((tagId, i) => {
      // **position 是 1-based**（VCP 约定，见参考库 file_tags：首 Tag position=1）。
      // 这一列参与原生图的 content/provenance 代际哈希，写成 0-based 会让
      // artifactSig 与生产库分叉、读出排名在近似并列处翻转（实测 A/C 两查询受影响）。
      this.db.prepare('INSERT OR IGNORE INTO file_tags (file_id, tag_id, position) VALUES (?, ?, ?)').run(fileId, tagId, i + 1)
    })
    // 孤儿 Tag GC（收窄 2026-09-29）：本篇改写可能把某 Tag 的最后一个引用带走——零引用的 tags 行
    // 会留在 tags 表里，被 connectedComponents（节点集=tags 全量）当成假孤岛，
    // 体检永远报「连通分量 2」（2026-09-28 实锤：memo_update 换 Tag 后 61,1）。
    // ⚠️ 只回收**本篇换掉的** tag：全表 GC（DELETE WHERE id NOT IN 全量子查询）会误杀
    // 「先批量 upsert、后逐篇写」调用方（import-dailynote 正是此序）里尚未落 file_tags
    // 的同批 Tag——下一篇引用已删行，FOREIGN KEY constraint failed（setup-selftest 实锤）。
    // GC 掉的 Tag 若真回来，按新 Tag 走闸门要理由——概念回归本就该重新自证。
    for (const r of removedTags) {
      this.db
        .prepare('DELETE FROM tags WHERE id = ? AND id NOT IN (SELECT tag_id FROM file_tags)')
        .run(Number(r.tag_id))
    }
    return { fileId, chunkId }
  }

  /** 语料体检用：已入库文件路径集合。 */
  filePaths(): Set<string> {
    return new Set(this.files().map((f) => f.path))
  }
}
