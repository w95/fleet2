import { ReactNode } from "react";

interface CardProps {
  title: string;
  value: string | number;
  subtitle?: string;
  className?: string;
}

export default function Card({ title, value, subtitle, className = "" }: CardProps) {
  return (
    <div className={`bg-gray-900 border border-gray-800 rounded-lg p-4 ${className}`}>
      <p className="text-sm text-gray-400">{title}</p>
      <p className="text-2xl font-bold text-white mt-1">{value}</p>
      {subtitle && <p className="text-xs text-gray-500 mt-1">{subtitle}</p>}
    </div>
  );
}
