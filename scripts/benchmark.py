#!/usr/bin/env python3
"""Single, non-overwriting reporting entry for the Linux course benchmarks."""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
GIB = 1024**3
PROFILES = ('medium', 'smoke', 'matrix', 'soak',
            'accept-smoke', 'full', 'course-plan', 'course', 'quick', 'standard', 'faults')


def stamp():
    return dt.datetime.now().astimezone().isoformat(timespec='seconds')


def save(path, data):
    tmp = path.with_suffix(path.suffix + '.tmp')
    tmp.write_text(data, encoding='utf8')
    tmp.replace(path)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def logical_size(root):
    size = 0
    for folder, _, files in os.walk(root):
        for name in files:
            try:
                p = Path(folder, name)
                if not p.is_symlink():
                    size += p.stat().st_size
            except FileNotFoundError:
                pass  # concurrent rename or compaction
    return size


def sample(state, work):
    size = logical_size(work)
    state['peak_bytes'] = max(size, state['peak_bytes'])
    state['final_bytes'] = size


def fmt_size(n):
    return f'{n / 1048576:,.2f} MiB'


def check_scatter(r):
    if not (r['wide_scan'] and r['query_repeats']==3 and
            r['query_ids']==len(r['target_ids'])==len(set(r['target_ids']))==100 and
            len(r['target_shard_counts'])==8 and min(r['target_shard_counts'])>0 and
            sum(r['target_shard_counts'])==100 and
            r['points_per_id']==r['query_end']-r['query_start']==100000 and
            r['query_points']==10000000 and len(r['scan_samples_ms'])==3 and
            set(r['aggregates'])=={'COUNT','SUM','MIN','MAX','AVG'} and
            all(a['buckets']==10000 and len(a['samples_ms'])==3 for a in r['aggregates'].values())):
        raise ValueError('分散查询规模或校验项不完整')


def scan_text(r):
    text = [
        f"一次 Scan 读取 {r['query_ids']} 个 ID，范围 [{r['query_start']}, {r['query_end']})，"
        f"每个 ID {r['points_per_id']:,} 点，实际返回 {r['query_points']:,} 点。",
        f"8 个分片的目标 ID 数依次为 {r['target_shard_counts']}。首次完整扫描 {r['scan_warmup_ms']:.3f} 毫秒，单列为预热。",
        f"正式查询 {r['query_repeats']} 次，共 {r['scan_wall_ms']:.3f} 毫秒。"
        f"单次 P50 / P95 / P99 为 {r['query_p50_ms']:.3f} / {r['query_p95_ms']:.3f} / "
        f"{r['query_p99_ms']:.3f} 毫秒。样本少时尾部分位数仅供参考。",
        f"各次延迟（毫秒） {r['scan_samples_ms']}。",
    ]
    text.append(f"按单次 P50 折算，每秒读取并核对 {r['query_points']*1000/r['query_p50_ms']:,.0f} 点。")
    for op, a in r['aggregates'].items():
        text.append(f"{op} 按 {a['window_ms']} 毫秒分桶，核对 {a['buckets']} 个结果。"
                    f"预热 {a['warmup_ms']:.3f} 毫秒，正式用时 {a['wall_ms']:.3f} 毫秒，"
                    f"单次中位数 {a['p50_ms']:.3f} 毫秒，样本 {a['samples_ms']}。")
    return text


def describe(row):
    """One human-readable paragraph per raw result; never infer missing timings."""
    if 'initial_records' in row:
        r = row
        text = [
            f"导入 {r['initial_records']:,} 点，写入 {r['initial_write_seconds']:.4f} 秒，"
            f"最终刷盘合并 {r['initial_flush_compact_seconds']:.4f} 秒。"
            f"共 {r['initial_total_seconds']:.4f} 秒，平均 {r['initial_points_per_second']:,.0f} 点/秒。",
        ]
        if r['append_records']:
            text.append(f"另追加 {r['append_records']:,} 点，含维护用时 {r['append_total_seconds']:.4f} 秒。")
        text += scan_text(r)
        text += [
            f"逐点核对及正常重开复查通过。重开 {r['recovery_open_ms']:.3f} 毫秒。"
            f"主进程峰值 RSS {r['peak_rss_kib']/1024:.2f} MiB，库大小 {fmt_size(r['disk_bytes'])}。"
        ]
        return text
    text = [f"{row['mode']}，分布 {row['distribution']}，{row['writers']} 写入配置、"
            f"{row['readers']} 读线程，批量 {row['batch']}。"
            f"最终可见 {row['visible_points']:,} 点，库大小 {fmt_size(row['disk_bytes'])}，"
            f"正常重开和核对 {row['recovery_ms']:.2f} 毫秒。"]
    if row['mode'] == 'invalid':
        text.append('本轮验证非法写入整批拒绝。')
    if row['points']:
        text.append(f"正式写入 {row['points']:,} 点，首批开始到末批返回 {row['write_span_ms']/1000:.4f} 秒，"
                    f"最终刷盘 {row['flush_seconds']:.4f} 秒，合并 {row['compact_seconds']:.4f} 秒。"
                    f"写批 P95 {row['write_p95_ms']:.3f} 毫秒。"
                    f"负载含尾部维护共 {row['seconds']:.4f} 秒，{row['points_per_second']:,.1f} 点/秒。")
    if row['queries']:
        span = '全部可见时间' if row['query_end']==2**63-1 else f"[0, {row['query_end']})"
        text.append(f"Scan 每次 {row['query_series']} 条序列，范围为{span}。"
                    f"共 {row['queries']:,} 次，累计返回 {row['query_returned_points']:,} 点，"
                    f"查询跨度 {row['scan_wall_ms']:.3f} 毫秒，按负载用时计 {row['queries_per_second']:,.2f} 次/秒。"
                    f"单次 P50 / P95 / P99 为 {row['query_p50_ms']:.3f} / "
                    f"{row['query_p95_ms']:.3f} / {row['query_p99_ms']:.3f} 毫秒。")
    if 'scatter' in row:
        text+=scan_text(row['scatter'])
    return text


def comparison(s):
    """Show only completed rounds. Keep mixed-load rates separate from import rates."""
    rows = s['rows']
    profile = s['profile']
    if not rows or profile not in ('medium', 'smoke'):
        return []
    if profile == 'medium':
        precision = (3, 3, 3, 0, 3, 3, 3)
        headers = ['写入 (s)', '刷盘合并 (s)', '导入总计 (s)', '写入 (点/秒)',
                   '单次 Scan P50 (ms)', '3 次 Scan 合计 (s)', '整轮 (s)']
        values = [[r['initial_write_seconds'], r['initial_flush_compact_seconds'],
                   r['initial_total_seconds'], r['initial_points_per_second'],
                   r['query_p50_ms'], r['scan_wall_ms']/1000, r['round_seconds']] for r in rows]
        note = ('每次 Scan 读取 100 个 ID 各 10 万点，共 1000 万点。写入吞吐含刷盘合并。'
                '整轮另含建库、预热、五种聚合和重开复查。')
    else:
        precision = (0, 0, 0, 0, 4, 3)
        headers = ['写入点数', '写入 (点/秒)', '查询次数', '返回总点数',
                   '单次 Scan P50 (ms)', '混合负载 (ms)']
        values = [[r['points'], r['points_per_second'], r['queries'], r['query_returned_points'],
                   r['query_p50_ms'], r['seconds']*1000] for r in rows]
        note = '读写并发，写入吞吐按混合负载耗时折算。此档仅检查执行流程。'
    complete = len(rows)==3 and not s.get('error') and s['status']=='执行成功'
    title = '三轮对照' if complete else f'已完成的 {len(rows)} 轮'
    lines = [f'## {title}', '', '| 轮次 | ' + ' | '.join(headers) + ' |',
             '|---|' + '---:|'*len(headers)]
    def line(label, numbers):
        cells = [f'{v:,.{digits}f}' for v,digits in zip(numbers,precision)]
        return f'| {label} | ' + ' | '.join(cells) + ' |'
    lines.extend(line(i, v) for i,v in enumerate(values,1))
    if complete:
        lines.append(line('各列中位数', [statistics.median(col) for col in zip(*values)]))
    return lines + ['', note, '']


def terminal(s):
    rows = s['rows']
    msg = f"{s['profile']} {s['status']} · 总耗时 {s['elapsed_s']:.3f} 秒"
    if s.get('error'):
        return msg + ' · ' + s['error']
    if s['profile']=='medium' and len(rows)==3:
        med = lambda k: statistics.median(r[k] for r in rows)
        msg += (f"\n3/3 轮通过 · 每轮 4000 万点 · 导入中位数 {med('initial_total_seconds'):.3f} 秒"
                f" · {med('initial_points_per_second'):,.0f} 点/秒"
                f"\n每次返回 1000 万点 · 各轮 Scan P50 中位数 {med('query_p50_ms'):.3f} 毫秒")
    elif s['profile']=='smoke':
        msg += f" · {len(rows)}/3 轮通过 · 共 {sum(r['queries'] for r in rows)} 次查询"
    elif s.get('teacher'):
        msg += f" · 通过 {s['teacher']['passed_cases']}/{s['teacher']['total_cases']} 项"
    elif s.get('checks'):
        msg += f" · 通过 {sum(s['checks'].values())}/{len(s['checks'])} 项检查"
    elif rows:
        msg += f" · {len(rows)} 组结果"
    elif s.get('faults'):
        msg += f" · 故障注入 {s['faults']} 例"
    return msg


def render(s):
    rows = s['rows']
    size = '未取得完整数据'
    if rows:
        if 'initial_records' in rows[0]:
            r = rows[0]
            size = f"每轮 {r['initial_records']+r['append_records']:,} 点，{r['series']:,} 条序列"
        else:
            def span(key):
                values = [x[key] for x in rows]
                lo, hi = min(values), max(values)
                return f'{lo:,}' if lo==hi else f'{lo:,} 至 {hi:,}'
            size = (f"正式写入合计 {sum(x['points'] for x in rows):,} 点，"
                    f"各阶段可见 {span('visible_points')} 点，序列数 {span('series')}")
    elif s.get('teacher'):
        size = f"教师测评共 {s['teacher']['total_cases']} 个用例，数据量依用例而定"
    elif s.get('faults'):
        size = f"故障注入 {s['faults']} 例"
    elif s['profile']=='course-plan':
        size = '仅生成计划，未写入'
    storage = '未采集'
    if rows:
        sizes = [r['disk_bytes'] for r in rows]
        storage = fmt_size(min(sizes))
        if storage!=fmt_size(max(sizes)):
            storage += ' 至 ' + fmt_size(max(sizes))
    lines = [f"# {s['profile']} 测评报告", '',
             '| 执行结果 | 整次墙钟 | 数据规模 | 各轮库文件大小 | 工作目录结束 / 采样峰值 |',
             '|---|---|---|---|---|',
             f"| {s['status']} | {s['elapsed_s']:.3f} 秒 | {size} | {storage} | "
             f"{fmt_size(s['final_bytes'])} / {fmt_size(s['peak_bytes'])} |", '']
    if s.get('error'):
        lines += ['**未完成**　'+s['error'], '仅列出已取得的结果。请查看 logs/ 和 raw/。', '']
    lines += comparison(s)
    lines += [
             f"开始于 {s['start']}，结束于 {s['end']}。源码标识 {s['revision']}。", '',
             '整次计时包含各轮建库、预热、查询、复查和子程序退出，不含编译及最终归档。'
             '文件大小按逻辑字节计。每秒采样工作目录，含日志和多轮库，可能漏过瞬时峰值。', '']
    if s.get('teacher'):
        t=s['teacher']
        lines += [f"教师用例通过 {t['passed_cases']}/{t['total_cases']}，驱动计时 {t['elapsed_sec']} 秒。"
                  "本项核对功能与正确性，未单独测量写入和查询延迟。", '']
    if s.get('checks'):
        lines += ['## 验收判定', ''] + [f"- {k}　{'通过' if v else '失败'}" for k,v in s['checks'].items()] + ['']
    if s.get('faults'):
        lines += [f"故障测试共 {s['faults']} 例，失败 {s['failed_faults']} 例。", '']
    if rows and 'initial_records' in rows[0] and not s.get('error'):
        med = lambda k: statistics.median(x[k] for x in rows)
        lines += ['## 写入与查询', '',
                  f"已取得 {len(rows)} 轮。初始导入耗时中位数 {med('initial_total_seconds'):.4f} 秒，"
                  f"吞吐中位数 {med('initial_points_per_second'):,.0f} 点/秒。"
                  f"各轮 Scan P50 的中位数为 {med('query_p50_ms'):.3f} 毫秒。", '',
                  'Scan 延迟含创建游标、流式读取、逐点核对与关闭。预热、聚合和重开复查另计。', '']
        if s['profile']=='medium':
            lines += ['分层选取 100 个 ID，每个 10 万点，其余 9900 个 ID 分摊 3000 万点。与历史均匀写入短测分开比较。','']
    elif s['profile']=='full' and rows:
        lines += ['## 导入后的规定查询与后续混合负载','',
                  '规定查询单独计时，位于导入后和混合负载前。混合阶段的短查询另计，不纳入规定查询延迟。','']
    elif rows:
        lines += ['读写跨度取最早请求开始至最晚请求完成。并发时二者重叠，不能相加。预加载和预热不计入正式写入点数。','']
    for i,r in enumerate(rows,1):
        elapsed = r.get('round_seconds')
        title = f"## 第 {i} 组" + (f"（{elapsed:.4f} 秒）" if elapsed is not None else '')
        lines += [title, ''] + ['- '+p for p in describe(r)] + ['']
    lines += ['原始数值见 raw/，命令、环境和完整指标见 summary.json，过程输出见 logs/。']
    return '\n'.join(lines)+'\n'


def collect(s,work,raw):
    profile=s['profile']
    for path in work.rglob('*'):
        if path.is_file() and (path.suffix in ('.json','.jsonl','.progress','.log','.rev','.code','.status','.sha256')
                               and not any(x.startswith(('shard-', 'COMMITLOG')) for x in path.relative_to(work).parts)):
            dst=raw/path.relative_to(work)
            dst.parent.mkdir(exist_ok=True,parents=True)
            shutil.copyfile(path,dst)
    if profile in ('quick','standard'):
        s['teacher']=json.loads(next(raw.glob('*/report.json')).read_text())['summary']
        if not s['teacher']['overall_passed']:
            raise ValueError('教师测评存在失败项')
    elif profile in ('matrix','soak','smoke','full','accept-smoke','faults'):
        if profile in ('full','accept-smoke'):
            names=['import.jsonl','mixed.jsonl','faults/results.jsonl']
        else:
            names=['results.jsonl']
        for name in names:
            with (raw/'out'/name).open() as f:
                for line in f:
                    r=json.loads(line)
                    if 'event' in r:
                        s['faults']+=1
                        s['failed_faults']+=int(not r['passed'])
                    else:
                        if not r['correctness']:
                            raise ValueError('负载核对失败')
                        if profile=='full' and name=='import.jsonl':
                            check_scatter(r['scatter'])
                            if r['points']!=100000000 or r['scatter']['query_start']!=1:
                                raise ValueError('全量导入规模或查询起点错误')
                        s['rows'].append(r)
        if profile in ('full','accept-smoke'):
            s['checks']=json.loads((raw/'out/summary.json').read_text())['checks']
        if profile=='smoke' and len(s['rows'])!=3:
            raise ValueError('smoke 未取得三轮完整结果')
        if profile!='faults' and not s['rows']:
            raise ValueError('没有完整结果')
    elif profile!='course-plan':
        for path in sorted(raw.glob('run-*.json')) if profile!='course' else [raw/'out/results.json']:
            r=json.loads(path.read_text())
            if not r['correctness']:
                raise ValueError('重开或查询核对失败')
            check_scatter(r)
            expected=(800000000,400000000,20001) if profile=='course' else (40000000,0,1)
            if (r['initial_records'],r['append_records'],r['query_start'])!=expected or r['series']!=10000:
                raise ValueError('导入或查询规模错误')
            if profile!='course':
                r['round_seconds']=s['timings'][int(path.stem.split('-')[1])-1]
            else:
                r['round_seconds']=s['timings'][0]
            s['rows'].append(r)
        if len(s['rows'])!=(3 if profile=='medium' else 1):
            raise ValueError('缺少完整轮次')


def run(args,work,report,s):
    mode=args.profile
    build=args.build.resolve()
    env=os.environ.copy()
    env['PYTHONDONTWRITEBYTECODE']='1'
    cores=sorted(os.sched_getaffinity(0))
    if len(cores)<4:
        raise ValueError('当前进程可用逻辑核少于 4 个')
    mask=','.join(map(str,cores[:4]))
    s['cpus']=mask
    if subprocess.check_output(['findmnt','-n','-o','FSTYPE','-T',work],text=True).strip() in ('tmpfs','ramfs'):
        raise ValueError('请选择持久化工作目录')
    free=shutil.disk_usage(work).free
    s['free_before']=free
    if mode in ('full','course') and (not args.allow_large or free<20*GIB):
        raise ValueError('大规模执行需显式 --allow-large 且至少预留 20 GiB')
    if mode=='medium' and free < 5*GIB:
        raise ValueError('工作盘余量不足，请预留临时文件和日志空间')

    def execute(command, result=None):
        cmd=['taskset','-c',mask]+[str(x) for x in command]
        s['commands'].append(cmd)
        print('开始', *cmd, flush=True)
        with (report/'logs'/f"{len(s['commands'])}.log").open('wb') as log:
            out=(work/result).open('xb') if result else log
            begin=time.monotonic()
            try:
                proc=subprocess.Popen(cmd,stdout=out,stderr=log,env=env,start_new_session=True)
                try:
                    while proc.poll() is None:
                        sample(s,work)
                        if shutil.disk_usage(work).free < GIB:
                            raise RuntimeError('剩余磁盘不足 1 GiB，已停止')
                        try:
                            proc.wait(timeout=1)
                        except subprocess.TimeoutExpired:
                            pass
                except BaseException:
                    if proc.poll() is None:
                        os.killpg(proc.pid,signal.SIGTERM)
                        try:
                            proc.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            os.killpg(proc.pid,signal.SIGKILL)
                            proc.wait()
                    raise
                if proc.returncode:
                    raise RuntimeError(f'子程序退出码 {proc.returncode}，见 logs/{len(s["commands"])}.log')
            finally:
                s['timings'].append(time.monotonic()-begin)
                if result:
                    out.close()
                sample(s,work)
    def binary(name):
        path=build/name
        s['binaries'][name]=digest(path)
        return path

    out=work/'out'
    if mode=='medium':
        exe=binary('mp_write_bench')
        for i in range(1,4):
            execute([exe,'--root',work/f'run-{i}-db','--medium'],f'run-{i}.json')
    elif mode in ('quick','standard'):
        env['OUT']=str(work)
        for k in ('B','W'):
            env[k]=str(Path(env[k]).resolve())
        s['binaries']['worker']=digest(Path(env['W']))
        execute(['bash','scripts/teacher_run.sh',mode])
    elif mode in ('matrix','smoke','soak'):
        execute(['bash','scripts/run-bench.sh','--binary',binary('tsdb_bench'),'--output',out,'--'+mode])
    elif mode in ('course','course-plan'):
        execute(['bash','scripts/run-course-benchmark.sh','--binary',binary('mp_write_bench'),
                 '--output',out,'--execute' if mode=='course' else '--plan-only'])
    elif mode=='faults':
        execute(['bash','scripts/run-fault-matrix.sh','--binary',binary('phase09_fault_matrix'),'--output',out])
    else:
        execute(['bash','scripts/run-acceptance.sh','--bench',binary('tsdb_bench'),
                 '--crash',binary('crash_probe'),'--recovery',binary('recovery_probe'),
                 '--fault',binary('phase09_fault_matrix'),'--output',out,'--cpus',mask,
                 '--full' if mode=='full' else '--smoke'])


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('profile',choices=PROFILES)
    p.add_argument('--build',type=Path,default=ROOT/'out/release')
    p.add_argument('--reports',type=Path,default=ROOT/'reports')
    p.add_argument('--data',type=Path,default=ROOT/'benchmark-data')
    p.add_argument('--allow-large',action='store_true')
    args=p.parse_args()
    for k in ('build','reports','data'):
        setattr(args,k,getattr(args,k).resolve())
    os.chdir(ROOT)
    if args.reports==args.data or args.reports in args.data.parents or args.data in args.reports.parents:
        p.error('报告目录与数据库目录必须分开')
    revision='unknown'
    if (ROOT/'.git').exists():
        revision=subprocess.check_output(['git','rev-parse','--short','HEAD'],text=True).strip()
        if subprocess.check_output(['git','status','--porcelain','--','bench','src','include','scripts','CMakeLists.txt']):
            revision+='-dirty'
    elif (ROOT/'SOURCE.sha256').exists():
        revision=digest(ROOT/'SOURCE.sha256')[:12]
    args.reports.mkdir(parents=True,exist_ok=True)
    prefix=dt.datetime.now().strftime('%Y%m%d-%H%M%S-')+revision+'-'+args.profile+'-'
    report=Path(tempfile.mkdtemp(prefix=prefix,dir=args.reports))
    work=args.data/report.name
    raw=report/'raw'
    raw.mkdir()
    (report/'logs').mkdir()
    print('报告目录',report,flush=True)
    s=dict(profile=args.profile,revision=revision,start=stamp(),host=os.uname().nodename,
           work=str(work),commands=[],binaries={},timings=[],rows=[],peak_bytes=0,final_bytes=0,
           faults=0,failed_faults=0,status='未完成')
    def stop(signum,frame):
        raise InterruptedError(f'收到信号 {signum}')
    signal.signal(signal.SIGTERM,stop)
    begin=time.monotonic()
    created=False
    try:
        work.mkdir(parents=True,exist_ok=False)
        created=True
        run(args,work,report,s)
    except (Exception,KeyboardInterrupt) as e:
        s['error']=str(e) or type(e).__name__
    s.update(elapsed_s=time.monotonic()-begin,end=stamp())
    try:
        if created:
            collect(s,work,raw)
        if not s.get('error'):
            s['status']='仅计划' if args.profile=='course-plan' else '执行成功'
        md=render(s)
    except Exception as e:
        s['status']='未完成'
        s['error']=s.get('error') or f'原始结果解析失败 {e!r}'
        md=render(dict(s,rows=[],teacher=None))
    save(report/'summary.json',json.dumps(s,ensure_ascii=False,indent=2)+'\n')
    save(report/'REPORT.md',md)
    print(terminal(s))
    print('完整报告',report/'REPORT.md')
    return int(bool(s.get('error')))


if __name__=='__main__':
    sys.exit(main())

