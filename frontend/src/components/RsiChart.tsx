import React from "react";
import { LineChart, Line, XAxis, YAxis, Tooltip, CartesianGrid, ReferenceLine, ResponsiveContainer } from "recharts";

type RsiEvent = {
  token_address: string;
  rsi: number;
  timestamp: string;
  price_in_sol: number;
};

export default function RsiChart({ data }: { data: RsiEvent[] }) {
  const map = data.map(d => ({ time: d.timestamp.slice(11,19), rsi: d.rsi }));
  return (
    <ResponsiveContainer width="100%" height="100%">
      <LineChart data={map}>
        <CartesianGrid strokeDasharray="3 3" />
        <XAxis dataKey="time" />
        <YAxis domain={[0,100]} />
        <Tooltip />
        <ReferenceLine y={70} stroke="#ff0000" strokeDasharray="3 3" />
        <ReferenceLine y={30} stroke="#00aa00" strokeDasharray="3 3" />
        <Line type="monotone" dataKey="rsi" dot={false} />
      </LineChart>
    </ResponsiveContainer>
  );
}
