import React from "react";
import { LineChart, Line, XAxis, YAxis, Tooltip, CartesianGrid, ResponsiveContainer } from "recharts";

type RsiEvent = {
  token_address: string;
  rsi: number;
  timestamp: string;
  price_in_sol: number;
};

export default function PriceChart({ data }: { data: RsiEvent[] }) {
  const map = data.map(d => ({ time: d.timestamp.slice(11,19), value: d.price_in_sol }));
  return (
    <ResponsiveContainer width="100%" height="100%">
      <LineChart data={map}>
        <CartesianGrid strokeDasharray="3 3" />
        <XAxis dataKey="time" />
        <YAxis domain={['auto','auto']} />
        <Tooltip />
        <Line type="monotone" dataKey="value" dot={false} />
      </LineChart>
    </ResponsiveContainer>
  );
}
