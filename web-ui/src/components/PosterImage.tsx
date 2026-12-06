import { useEffect, useState } from 'preact/hooks';
import type { JSX } from 'preact';

interface PosterImageProps {
  src?: string;
  alt: string;
  className?: string;
  loading?: 'lazy' | 'eager';
  fallback: JSX.Element;
}

export function PosterImage({
  src,
  alt,
  className = 'w-full h-full object-cover',
  loading = 'lazy',
  fallback,
}: PosterImageProps) {
  const [activeSrc, setActiveSrc] = useState(src ?? '');
  const [triedMirror, setTriedMirror] = useState(false);
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    setActiveSrc(src ?? '');
    setTriedMirror(false);
    setFailed(false);
  }, [src]);

  if (!activeSrc || failed) {
    return fallback;
  }

  const handleError = () => {
    if (!triedMirror && activeSrc.includes('image.tmdb.org')) {
      setTriedMirror(true);
      setActiveSrc(activeSrc.replace('image.tmdb.org', 'imagetmdb.com'));
      return;
    }
    setFailed(true);
  };

  return (
    <img
      src={activeSrc}
      alt={alt}
      referrerPolicy="no-referrer"
      onError={handleError}
      className={className}
      loading={loading}
    />
  );
}
