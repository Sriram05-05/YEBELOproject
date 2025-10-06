import React, { useEffect, useRef, useState } from "react";
import PriceChart from "../components/PriceChart";
import RsiChart from "../components/RsiChart";

type RsiEvent = {
  token_address: string;
  rsi: number;
  timestamp: string;
  price_in_sol: number;
};

export default function Home() {
  const [tokenList, setTokenList] = useState<string[]>([]);
  const [dataMap, setDataMap] = useState<Record<string, RsiEvent[]>>({});
  const [selected, setSelected] = useState<string | null>(null);
  const wsRef = useRef<WebSocket | null>(null);

  useEffect(() => {
    const ws = new WebSocket("ws://localhost:9001");
    ws.onopen = () => console.log("WS connected");
    ws.onmessage = (ev) => {
      try {
        const parsed: RsiEvent = JSON.parse(ev.data);
        setDataMap(prev => {
          const arr = prev[parsed.token_address] ? [...prev[parsed.token_address]] : [];
          arr.push(parsed);
          if (arr.length > 200) arr.shift();
          const next = { ...prev, [parsed.token_address]: arr };
          setTokenList(Object.keys(next));
          if (!selected) setSelected(parsed.token_address);
          return next;
        });
      } catch (e) {
        console.error(e);
      }
    };
    ws.onclose = () => console.log("WS closed");
    ws.onerror = console.error;
    wsRef.current = ws;
    return () => ws.close();
  }, []);

  const current = selected ? dataMap[selected] ?? [] : [];

  return (
    <div style={{ padding: 20 }}>
      <h1>Real-time RSI Dashboard</h1>
      <div style={{ marginBottom: 12 }}>
        <label>Token: </label>
        <select value={selected ?? ""} onChange={(e) => setSelected(e.target.value)}>
          {tokenList.map(t => <option key={t} value={t}>{t}</option>)}
        </select>
        <span style={{ marginLeft: 12 }}>
          Current Price: {current.length ? current[current.length - 1].price_in_sol.toFixed(6) : "--"} |
          RSI: {current.length ? current[current.length - 1].rsi.toFixed(2) : "--"}
        </span>
      </div>

      <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 20 }}>
        <div style={{ height: 300 }}>
          <h3>Price</h3>
          <PriceChart data={current} />
        </div>
        <div style={{ height: 300 }}>
          <h3>RSI</h3>
          <RsiChart data={current} />
        </div>
      </div>
    </div>
  );
}
