/**
 * src/reimport.ts — 孤儿重灌（BUG-0930 的执行通道，2026-12-05 从人工脚本改为自动触发）。
 *
 * 判据与 `scripts/reimport-orphans.mjs` 逐字一致：`dailynote/<bucket>/*.md` 是真源、
 * 库内 `files` 行是派生面；**库内无行的 .md = 孤儿**。重灌走 `writeDiaryCore` 全管线
 * （Tag 闸门 / 去重 / 嵌入 / 体检增量），与 memo_write 同一道闸，绝不绕过。
 *
 * 两个触发点（tripwire 自动化的两半，见 daemon.ts / index.ts）：
 *   ① 启动：进程起来、服务会话前扫一次——WAL 回卷发生在**进程边界**，只有在重启后可见；
 *   ② 守护轮 tripwire：`files` 行数环比净下降、且**本轮没有退役**（合法删除/合并）→ 写一次。
 *
 * 安全边界（每条都有事故依据）：
 *   · 只写孤儿，绝不改写已有行（已有行可能刚被 memo_update 刷新）；
 *   · 单篇失败只记 rejected，不中断其余篇（与脚本一致）；
 *   · 上限 maxFiles（缺省 50）——异常大桶不因为一次配置错误把整桶重灌；
 *   · 是否该跑、跑几次由调用方决定（daemon 每进程只允许 1 次），本模块不自作主张。
 */
import { mkdirSync, readFileSync, readdirSync, renameSync } from 'node:fs'
import { basename, join, resolve } from 'node:path'
import { parseTagLine } from './drafts.js'
import { writeDiaryCore } from './tools.js'
import type { WorkspaceRuntime } from './workspace.js'

export interface OrphanScan {
  /** 桶的 dailynote 目录（缺省不存在时 dailynote=0、orphans=[]）。 */
  bucketDir: string
  /** dailynote 里的 .md 篇数。 */
  dailynote: number
  /** 库内 files 行数。 */
  known: number
  /** 库内无行、需要重灌的文件名。 */
  orphans: string[]
}

/** 只读扫描：不写库、不动盘。启动自检与 tripwire 都用它取证。 */
export function scanOrphans(workspace: WorkspaceRuntime): OrphanScan {
  const bucketDir = join(workspace.paths.root, 'dailynote', workspace.paths.bucket)
  const empty: OrphanScan = { bucketDir, dailynote: 0, known: 0, orphans: [] }
  let names: string[]
  try {
    names = readdirSync(bucketDir).filter((f) => f.endsWith('.md')).sort()
  } catch {
    return empty
  }
  const known = new Set(workspace.store.files().map((r) => basename(r.path)))
  return { bucketDir, dailynote: names.length, known: known.size, orphans: names.filter((f) => !known.has(f)) }
}

export interface ReimportOutcome {
  scanned: OrphanScan
  written: number
  rejected: Array<{ name: string; reason: string }>
  /** 重灌前后库内 files 行数（判据：after === before + written）。 */
  filesBefore: number
  filesAfter: number
  /** 因 maxFiles 截断而未处理的孤儿数（0 = 全部处理）。 */
  truncated: number
  /** 重灌成功后归档的原始 .md 篇数（避免同一篇在下次启动被再判孤儿）。 */
  archived: number
  /** 因到达 deadline 提前收手时的标记（'deadline'）；正常跑完为 undefined。 */
  stopped?: string
}

/**
 * 把孤儿 .md 重灌回库。调用方负责选时机与配额；本函数只做「扫 + 写」。
 * 内部会拿 workspace 串行闸（writeDiaryCore 自己会 withDb，同上下文重入直通）。
 */
export async function reimportOrphans(
  workspace: WorkspaceRuntime,
  opts: { reason: string; maxFiles?: number; deadline?: number; log?: (level: 'info' | 'warn', message: string) => void },
): Promise<ReimportOutcome> {
  /* 整段持工作区串行闸：writeDiaryCore 自己会入闸（同上下文重入直通），但**写完之后的统计读**
   * （store.files()）若留在闸外，会撞上重灌触发的原生 AsyncTask（artifact 重建）→ store-busy 护栏
   * （2026-12-05 VDS 实测：写成功、却在最后一行统计时抛 store-busy，整段被记成 startup-orphan-scan-failed）。 */
  return workspace.withDb(() => reimportOrphansLocked(workspace, opts))
}

async function reimportOrphansLocked(
  workspace: WorkspaceRuntime,
  opts: { reason: string; maxFiles?: number; log?: (level: 'info' | 'warn', message: string) => void },
): Promise<ReimportOutcome> {
  const maxFiles = Math.max(1, opts.maxFiles ?? 50)
  const scan = scanOrphans(workspace)
  const outcome: ReimportOutcome = {
    scanned: scan,
    written: 0,
    rejected: [],
    filesBefore: scan.known,
    filesAfter: scan.known,
    truncated: Math.max(0, scan.orphans.length - maxFiles),
    archived: 0,
  }
  if (scan.orphans.length === 0) return outcome

  for (const name of scan.orphans.slice(0, maxFiles)) {
    /* 关闭路径的硬预算：进程退出等待只有 5s，到点必须收手（已写的由 checkpoint 钉住）。 */
    if (opts.deadline !== undefined && Date.now() > opts.deadline) {
      outcome.stopped = 'deadline'
      opts.log?.('warn', `reimport ${opts.reason} stopped=deadline（预算用尽，剩余 ${scan.orphans.length - outcome.written - outcome.rejected.length} 篇留给启动扫描）`)
      break
    }
    try {
      const content = readFileSync(join(scan.bucketDir, name), 'utf8')
      const tags = parseTagLine(content)
      const title = (content.match(/^#\s+(.+)$/m) ?? [])[1]?.trim() ?? ''
      const date = (name.match(/^(\d{4}-\d{2}-\d{2})/) ?? [])[1] ?? new Date().toISOString().slice(0, 10)
      const res = await writeDiaryCore(workspace, {
        content,
        tags,
        title,
        date,
        bucket: workspace.paths.bucket,
        newTagReason: `孤儿重灌（${opts.reason}）：原日记行在进程边界被 WAL 回卷静默删除，恢复原 Tag 词汇`,
        toolName: 'reimport-orphans',
        preamble: `孤儿重灌 ${opts.reason} ${name}`,
      })
      if (res.status === 'written') {
        outcome.written += 1
        opts.log?.('info', `reimport ${opts.reason} ✅ ${name} chunkId=${res.chunkId}`)
        /* 写入按新文件名落盘（date-时间戳-slug），原始 .md 仍是「无行孤儿」——
         * 不归档它，下次启动扫描会再判一次孤老（内容重复会被去重闸门拒掉，只剩噪声，
         * 严重时每轮都试写一次）。归档到 <root>/archive/，人可读、不删除。 */
        const originalPath = join(scan.bucketDir, name)
        if (res.filePath && resolve(res.filePath) !== resolve(originalPath)) {
          try {
            const archiveDir = join(workspace.paths.root, 'archive')
            mkdirSync(archiveDir, { recursive: true })
            renameSync(originalPath, join(archiveDir, name))
            outcome.archived += 1
          } catch (e) {
            opts.log?.('warn', `reimport ${opts.reason} 归档原始件失败 ${name}: ${String((e as Error)?.message ?? e)}`)
          }
        }
      } else {
        outcome.rejected.push({ name, reason: res.report.split('\n')[0] ?? '' })
        opts.log?.('warn', `reimport ${opts.reason} ❌ ${name}: ${outcome.rejected[outcome.rejected.length - 1].reason}`)
      }
    } catch (e) {
      const reason = String((e as Error)?.message ?? e)
      outcome.rejected.push({ name, reason })
      opts.log?.('warn', `reimport ${opts.reason} ❌ ${name}: ${reason}`)
    }
  }
  outcome.filesAfter = workspace.store.files().length
  return outcome
}
