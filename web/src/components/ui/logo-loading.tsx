import React from 'react';
import { loadingMark } from '@/config/brandAssets';

interface LogoLoadingProps {
  size?: number;
  color?: string;
  className?: string;
  style?: React.CSSProperties;
}

function LogoLoading({ size = 60, color = 'currentColor', className = '', style = {} }: LogoLoadingProps) {
  return (
    <div
      className={`logo-loading-wrap ${className}`}
      style={{
        width: size,
        height: size,
        display: 'inline-block',
        ...style
      }}
    >
      <svg
        width={size}
        height={size}
        viewBox={loadingMark.viewBox}
        fill="none"
        xmlns="http://www.w3.org/2000/svg"
        style={{
          width: '100%',
          height: '100%',
          filter: 'drop-shadow(0 0 6px var(--color-accent-overlay))',
        }}
      >
        {loadingMark.paths.map((path, index) => (
          <path
            key={path.d}
            className={`logo-loading-path${index + 1}`}
            d={path.d}
            stroke={color}
            strokeWidth="3"
            strokeLinecap={path.linecap}
            style={{
              strokeDasharray: 260,
              strokeDashoffset: 260,
              // Each stroke trails the one before it by 0.2s.
              // eslint-disable-next-line no-restricted-syntax -- the draw loop's period and its in-out stroke, which no token names
              animation: `logo-loading-draw-reverse 4s ease-in-out ${index ? `${(index * 0.2).toFixed(1)}s ` : ''}infinite`,
            }}
          />
        ))}
      </svg>

      <style>{`
        @keyframes logo-loading-draw-reverse {
          0%   { stroke-dashoffset: 260; }
          30%  { stroke-dashoffset: 0; }
          55%  { stroke-dashoffset: 0; }
          85%  { stroke-dashoffset: 260; }
          100% { stroke-dashoffset: 260; }
        }
        /* The loop rests undrawn, so under reduced motion, where it runs once
           and stops, the mark holds drawn instead. */
        @media (prefers-reduced-motion: reduce) {
          .logo-loading-wrap path {
            animation: none !important;
            stroke-dashoffset: 0 !important;
          }
        }
      `}</style>
    </div>
  );
}

export default LogoLoading;
