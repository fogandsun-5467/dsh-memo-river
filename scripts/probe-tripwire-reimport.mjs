#!/usr/bin/env node
/**
 * probe-tripwire-reimport.mjs — tripwire 自动重灌的行为探针（2026-12-05）。
 *
 * 判据（每条对应一条用户可见行为，全部可复现）：
 *   P1 基线轮：files 行数被记住，无 tripwire 行。
 *   P2 回卷轮：直接删 files 行（模拟 WAL 回卷）→ ROLLBACK-TRIPWIRE + 自动重灌；
 *      files 行数恢复、dailynote 未增删、health.log 落 ROLLBACK-REIMPORT。
 *   P3 静默轮：重灌已恢复，再跑一轮不得重复写（无第二次 REIMPORT）。
 *   P4 合法退役轮：noteDiaryRetired(1) + 删行（模拟 memo_merge 退役）→ 只告警、不重灌
 *      （skipped=retired-this-round），files 保持下降后的值。
 *
 * 用法：node scripts/probe-tripwire-reimport.mjs
 * 隔离：自建 DSH_HOME 与工作区，退出即删（不碰生产桶）。
 */
import { mkdirSync, rmSync, readFileSync, existsSync, writeFileSync, readdirSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'

const root = join(tmpdir(), `memo-tripwire-probe-${process.pid}`)
process.env.DSH_HOME = join(root, 'dsh-home')
const cwd = join(root, 'ws')
mkdirSync(join(process.env.DSH_HOME), { recursive: true })
mkdirSync(cwd, { recursive: true })

const { Config } = await import('../lib/index.js')
const { acquireWorkspace, releaseAllWorkspaces } = await import('../lib/workspace.js')
const { writeDiaryCore } = await import('../lib/tools.js')
const { WorkspaceDaemon } = await import('../lib/daemon.js')

const config = Config({ intervalMs: 60_000, maintenance: { drafts: false } })
const ws = acquireWorkspace(cwd, config)
const logs = []
const log = (level, msg) => { logs.push(`[${level}] ${msg}`) }
const daemon = new WorkspaceDaemon({ config, workspace: ws, log, setInterval: () => () => {}, takeDrafts: () => [] })

const diary = (n, body) => `# 探针日记 ${n}

${body}

Tag: 探针语料, 自动重灌验收, 回卷模拟`

async function write(name, body) {
  const date = '2026-12-05'
  const res = await writeDiaryCore(ws, {
    content: diary(name, body),
    tags: ['探针语料', '自动重灌验收', '回卷模拟'],
    title: `探针日记 ${name}`,
    date,
    bucket: ws.paths.bucket,
    newTagReason: '探针自带语料，仅用于隔离桶',
    toolName: 'probe',
    preamble: 'probe',
  })
  if (res.status !== 'written') throw new Error(`写入失败 ${name}: ${res.report.split('\n')[0]}`)
  return res
}
const filesCount = () => ws.store.files().length
const health = () => { try { return readFileSync(ws.paths.healthLogPath, 'utf8') } catch { return '' } }
const mark = (t) => ({ t, tripwire: (health().match(/ROLLBACK-TRIPWIRE/g) || []).length, reimport: (health().match(/ROLLBACK-REIMPORT/g) || []).length })
let fails = 0
const check = (ok, name, detail) => { console.log(`${ok ? 'PASS' : 'FAIL'} ${name} :: ${detail}`); if (!ok) fails += 1 }

try {
  await write('A', '第一篇：自动重灌的对照组。')
  await write('B', '第二篇：将被模拟回卷删掉行的那一篇。')
  await write('C', '第三篇：用于合法退役路径。')
  const base = filesCount()

  // P1 基线轮
  await daemon.runOnce()
  const m1 = mark('p1')
  check(filesCount() === base && m1.tripwire === 0, 'P1 基线轮', `files=${filesCount()} tripwire=${m1.tripwire}`)

  // P2 回卷轮：直接删 B 的 files 行（WAL 回卷的等价形态）
  const victim = ws.store.files().find((f) => String(f.path).includes('b-') || String(f.path).includes('-b'))
  const rows = ws.store.files()
  const target = victim ?? rows[rows.length - 1]
  ws.store.run('DELETE FROM chunks WHERE file_id = ?', target.id)
  ws.store.run('DELETE FROM file_tags WHERE file_id = ?', target.id)
  ws.store.run('DELETE FROM files WHERE id = ?', target.id)
  const afterDelete = filesCount()
  await daemon.runOnce()
  const m2 = mark('p2')
  check(afterDelete === base - 1, 'P2a 模拟回卷', `files ${base}→${afterDelete}`)
  check(m2.tripwire >= 1 && m2.reimport >= 1, 'P2b tripwire 触发重灌', `tripwire=${m2.tripwire} reimport=${m2.reimport}`)
  check(filesCount() === base, 'P2c 行数恢复', `files=${filesCount()}（期望 ${base}）`)
  const dn = readdirSync(join(ws.paths.root, 'dailynote', ws.paths.bucket)).filter((f) => f.endsWith('.md')).length
  check(dn === 3, 'P2d dailynote 未增删', `md=${dn}`)

  // P3 静默轮：不得重复写
  await daemon.runOnce()
  const m3 = mark('p3')
  check(m3.reimport === m2.reimport, 'P3 不重复重灌', `reimport=${m3.reimport}（期望仍为 ${m2.reimport}）`)
  check(filesCount() === base, 'P3b 行数不再变化', `files=${filesCount()}`)

  // P4 合法退役轮：noteDiaryRetired + 删行 → 只告警
  const rowC = ws.store.files().find((f) => f.id !== target.id)
  ws.noteDiaryRetired(1)
  ws.store.run('DELETE FROM chunks WHERE file_id = ?', rowC.id)
  ws.store.run('DELETE FROM file_tags WHERE file_id = ?', rowC.id)
  ws.store.run('DELETE FROM files WHERE id = ?', rowC.id)
  const afterRetire = filesCount()
  await daemon.runOnce()
  const m4 = mark('p4')
  check(m4.tripwire > m2.tripwire, 'P4a 退役也被告警', `tripwire=${m4.tripwire}`)
  check(m4.reimport === m2.reimport, 'P4b 退役不重灌', `reimport=${m4.reimport}（期望仍为 ${m2.reimport}）`)
  check(filesCount() === afterRetire, 'P4c files 保持下降后值', `files=${filesCount()}（期望 ${afterRetire}）`)
  check(/skipped=retired-this-round/.test(logs.join('\n')), 'P4d 日志写明跳过原因', 'skipped=retired-this-round')
} catch (e) {
  console.error('EXCEPTION', e?.stack ?? e)
  fails += 1
} finally {
  try { releaseAllWorkspaces() } catch {}
  try { rmSync(root, { recursive: true, force: true }) } catch {}
}

console.log(`\n--- 探针日志 ---\n${logs.join('\n')}`)
console.log(fails === 0 ? '\nALL PASS' : `\nFAILED ${fails}`)
process.exit(fails === 0 ? 0 : 1)
