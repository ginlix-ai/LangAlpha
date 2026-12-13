import { useEffect, useRef } from "react";
import { cn } from "@/lib/utils";

const LOADER_FRAMES = [
  [14, 7, 0, 8, 6, 13, 20],
  [14, 7, 13, 20, 16, 27, 21],
  [14, 20, 27, 21, 34, 24, 28],
  [27, 21, 34, 28, 41, 32, 35],
  [34, 28, 41, 35, 48, 40, 42],
  [34, 28, 41, 35, 48, 42, 46],
  [34, 28, 41, 35, 48, 42, 38],
  [34, 28, 41, 35, 48, 30, 21],
  [34, 28, 41, 48, 21, 22, 14],
  [34, 28, 41, 21, 14, 16, 27],
  [34, 28, 21, 14, 10, 20, 27],
  [28, 21, 14, 4, 13, 20, 27],
  [28, 21, 14, 12, 6, 13, 20],
  [28, 21, 14, 6, 13, 20, 11],
  [28, 21, 14, 6, 13, 20, 10],
  [14, 6, 13, 20, 9, 7, 21],
];

interface DotLoaderProps {
  className?: string;
  dotClassName?: string;
}

export function DotLoader({ className, dotClassName }: DotLoaderProps) {
  const gridRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!gridRef.current) return;
    const dots = Array.from(gridRef.current.children);
    let index = 0;
    const interval = setInterval(() => {
      const frame = LOADER_FRAMES[index];
      dots.forEach((dot, i) => dot.classList.toggle("active", frame.includes(i)));
      index = (index + 1) % LOADER_FRAMES.length;
    }, 100);
    return () => clearInterval(interval);
  }, []);

  return (
    <div ref={gridRef} className={cn("grid w-fit grid-cols-7 gap-0.5", className)}>
      {Array.from({ length: 49 }).map((_, i) => (
        <div key={i} className={cn("h-1.5 w-1.5 rounded-sm", dotClassName)} />
      ))}
    </div>
  );
}
