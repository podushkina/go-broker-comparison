#!/usr/bin/env python3
"""Generate printable vector charts and LaTeX tables from measured data only."""
import csv
import json
import math
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "report"
FIG = OUT / "figures"
FIG.mkdir(parents=True, exist_ok=True)


def read_csv(name):
    path = ROOT / "results" / name
    if not path.exists():
        return []
    with path.open() as f:
        return list(csv.DictReader(f))


def esc(t):
    return "".join({"&":r"\&","%":r"\%","_":r"\_","#":r"\#","$":r"\$","{":r"\{","}":r"\}","\\":r"\textbackslash{}","~":r"\textasciitilde{}","^":r"\textasciicircum{}"}.get(c,c) for c in str(t))


def chart(name, groups, series, unit):
    """Tiny dependency-free PDF vector chart; all labels are ASCII."""
    w,h=510,230
    p=[]
    colors=[(.13,.35,.59),(.85,.37,.12),(.26,.58,.42),(.55,.40,.70)]
    def line(x,y,x2,y2): p.append(f"0.8 w {x} {y} m {x2} {y2} l S")
    def label(x,y,s,size=10):
        s=str(s).replace("\\","\\\\").replace("(","\\(").replace(")","\\)")
        p.append(f"0 0 0 rg BT /F1 {size} Tf {x:.1f} {y:.1f} Td ({s}) Tj ET")
    peak=max((v for _,vals in series for v in vals if v is not None),default=1)*1.12 or 1
    raw=peak/4
    scale=10**math.floor(math.log10(raw))
    tick=next(i*scale for i in (1,2,2.5,5,10) if i*scale>=raw)
    high=4*tick
    def number(v):
        return f"{v:,.3f}".rstrip("0").rstrip(".").replace(","," ")
    for i in range(5):
        y=40+150*i/4
        p.append(".84 .86 .89 RG")
        line(55,y,495,y); label(8,y-3,number(high*i/4),9)
    label(8,207,unit,9)
    step=440/len(groups)
    bar=min(45,(step-14)/len(series))
    for j,group in enumerate(groups):
        center=55+step*(j+.5)
        label(center-3*len(group),24,group)
        for k,(_,vals) in enumerate(series):
            v=vals[j]
            if v is None: continue
            x=center-bar*len(series)/2+k*bar
            height=150*v/high
            p.append("%s %s %s rg %.2f 40 %.2f %.2f re f"%(*colors[k%len(colors)],x,bar-4,height))
            label(x,41+height,number(v),8)
    for k,(title,_) in enumerate(series):
        x=120+k*95
        p.append("%s %s %s rg %s 210 9 9 re f"%(*colors[k%len(colors)],x))
        label(x+13,210,title,9)
    stream="\n".join(p).encode()
    objects=[b"<< /Type /Catalog /Pages 2 0 R >>",b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
      f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {w} {h}] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>".encode(),
      b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",f"<< /Length {len(stream)} >>\nstream\n".encode()+stream+b"\nendstream"]
    data=b"%PDF-1.4\n"; offsets=[0]
    for i,obj in enumerate(objects,1):
        offsets.append(len(data)); data+=f"{i} 0 obj\n".encode()+obj+b"\nendobj\n"
    pos=len(data); data+=f"xref\n0 {len(offsets)}\n0000000000 65535 f \n".encode()
    data+=b"".join(f"{x:010d} 00000 n \n".encode() for x in offsets[1:])
    data+=f"trailer\n<< /Size {len(offsets)} /Root 1 0 R >>\nstartxref\n{pos}\n%%EOF\n".encode()
    (FIG/(name+".pdf")).write_bytes(data)


def table(headers, rows):
    if len(rows)>10:
        return "".join(table(headers,rows[i:i+10]) for i in range(0,len(rows),10))
    return (r"\begin{center}\small\setlength{\tabcolsep}{4pt}\begin{tabular}{"+"l"*len(headers)+r"}\toprule\tablehead "+"\n"
            +" & ".join(map(esc,headers))+r" \\ \midrule"+"\n"
            +"\n".join(" & ".join(map(esc,r))+r" \\" for r in rows)
            +"\n"+r"\bottomrule\end{tabular}\end{center}"+"\n")


def figure(name, caption):
    return r"\begin{figure}[H]\centering\includegraphics[width=.95\linewidth]{figures/"+name+r".pdf}\caption{"+caption+r"}\end{figure}"+"\n"


def main():
    titles={"kafka":"Kafka","rabbitmq":"RabbitMQ"}
    for name in ("fresh_throughput.pdf","fresh_p95.pdf"):
        (FIG/name).unlink(missing_ok=True)
    results=read_csv("summary.csv")
    if not results:
        (OUT/"generated.tex").write_text("Экспериментальный стенд подготовлен к запуску. Численные результаты отсутствуют до выполнения измерений; этот раздел формируется автоматически из CSV с результатами.\n")
        return
    meta_path=ROOT/"results/environment.json"
    meta=json.loads(meta_path.read_text()) if meta_path.exists() else {}
    txt="Дата прогона: "+esc(meta.get("date","—"))+". Платформа: "+esc(meta.get("host","—"))+". Docker: "+esc(meta.get("docker","—"))+".\n"
    txt+=r"\subsection{Целостность и пропускная способность}"+"\n"
    txt+=table(["Брокер","N","Цель/s","Подтв.","Уник.","Дубл.","Проп.","Ош.","msg/s"],
      [[titles[r["broker"]],r["count"],r["target_rate"],r["confirmed"],r["unique_processed"],r["duplicates"],r["missing"],r["errors"],r["throughput"]] for r in results])
    txt+=r"\subsection{Задержка и фактический темп}"+"\n"
    txt+=table(["Брокер","N","Цель/s","Факт/s","p50, мс","p95, мс","p99, мс","Статус"],
      [[titles[r["broker"]],r["count"],r["target_rate"],r["actual_rate"],r["p50_ms"],r["p95_ms"],r["p99_ms"],r["status"]] for r in results])
    for prefix,key,name,unit,caption in [("throughput","throughput","fresh_throughput","msg/s","Сквозная пропускная способность (медиана успешных прогонов)."),("latency","p95_ms","fresh_p95","milliseconds","95-й перцентиль задержки (медиана успешных прогонов).")]:
        rows=[r for r in results if r["scenario"].startswith(prefix) and r["status"]=="ok" and r[key]!=""]
        groupkey="count" if prefix=="throughput" else "target_rate"
        groups=sorted({r[groupkey] for r in rows},key=int)
        if groups:
            def med(b,g):
                values=[float(r[key]) for r in rows if r["broker"]==b and r[groupkey]==g]
                return median(values) if values else None
            chart(name,groups,[(titles[b],[med(b,g) for g in groups]) for b in titles],unit)
            txt+=figure(name,caption)
    replay=ROOT/"results/replay.json"
    if replay.exists():
        txt+=r"\subsection{Повторное чтение}"+"\n"
        txt+=table(["Брокер","Исходных","Старая группа/очередь","Повтор","Статус"],[[titles[r["broker"]],r["original"],r["same_group_or_queue"],r["reread"],r["status"]] for r in json.loads(replay.read_text())])
    failures=ROOT/"results/failures.txt"
    if failures.exists() and failures.read_text().strip():
        txt+="Часть сценариев завершилась ошибкой; подробности сохранены в журнале failures.txt.\n"
    txt+=r"\subsection{Интерпретация результатов}"+"\n"
    for scenario,groupkey,metric,unit in [("throughput","count","throughput","сообщ./с"),("latency","target_rate","p95_ms","мс")]:
        good=[r for r in results if r["scenario"].startswith(scenario) and r["status"]=="ok" and r[metric]!=""]
        for g in sorted({r[groupkey] for r in good},key=int):
            values={b:[float(r[metric]) for r in good if r["broker"]==b and r[groupkey]==g] for b in titles}
            if not all(values.values()): continue
            k,q=(median(values[b]) for b in titles)
            if scenario=="throughput":
                txt+=f"При N={g} сквозная скорость составила {k:.2f} {unit} для Kafka и {q:.2f} {unit} для RabbitMQ. "
                if k!=q:
                    leader="Kafka" if k>q else "RabbitMQ"
                    txt+=f"В данном профиле {leader} показал более высокую скорость. "
            else:
                txt+=f"При целевом темпе {g} сообщ./с p95 составил {k:.3f} {unit} для Kafka и {q:.3f} {unit} для RabbitMQ. "
                txt+="При интерпретации следует учитывать фактический темп публикации из таблицы. "
            txt+="\n\n"
    if replay.exists():
        observed=json.loads(replay.read_text())
        if len(observed)==2 and all(r["status"]=="ok" for r in observed):
            txt+="Проверка повторного чтения подтвердила различие моделей: после подтверждения новая группа Kafka повторно получила исходные записи, а обычная очередь RabbitMQ уже не содержала обработанных сообщений. У Kafka сохранение истории позволяет повторно вычислять аналитические представления.\n"
    if not failures.exists() or not failures.read_text().strip():
        good=[r for r in results if r["status"]=="ok"]
        if len(good)==len(results):
            txt+="Во всех представленных успешных сценариях число уникальных обработанных сообщений совпало с числом подтверждённых публикаций; это функциональная проверка, а не доказательство exactly-once.\n"
    txt+="Полученные числа относятся к конкретной локальной конфигурации, а не к предельной производительности брокеров.\n"
    (OUT/"generated.tex").write_text(txt)


if __name__=="__main__":
    main()
