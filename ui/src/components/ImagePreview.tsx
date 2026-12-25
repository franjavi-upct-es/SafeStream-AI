// ui/src/components/ImagePreview.tsx
// Images are blurred until the auditor chooses to look (moderator wellbeing).
// Render it with `key={path}` so a new image starts from a clean state.

import { useEffect, useState } from 'react';

import type { Api } from '../api/client';

interface Props {
  api: Api;
  path: string;
  revealed: boolean;
  onToggle: () => void;
}

export function ImagePreview({ api, path, revealed, onToggle }: Props) {
  const [url, setUrl] = useState<string | null>(null);
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    let objectUrl: string | null = null;
    let cancelled = false;
    api
      .mediaUrl(path)
      .then((u) => {
        objectUrl = u;
        if (cancelled) URL.revokeObjectURL(u);
        else setUrl(u);
      })
      .catch(() => !cancelled && setFailed(true));
    return () => {
      cancelled = true;
      if (objectUrl) URL.revokeObjectURL(objectUrl);
    };
  }, [api, path]);

  if (failed)
    return <p className="text-muted">The image could not be loaded.</p>;
  if (!url)
    return (
      <div
        className="h-64 animate-pulse rounded-lg bg-raised"
        aria-label="Loading image"
      />
    );
  return (
    <figure className="space-y-2">
      <img
        src={url}
        alt="Content under review"
        className={`max-h-96 rounded-lg ${revealed ? '' : 'blur-2xl saturate-50'}`}
      />
      <button
        type="button"
        onClick={onToggle}
        className="text-sm text-muted underline"
      >
        {revealed ? 'Blur the image' : 'Reveal the image'} <kbd>v</kbd>
      </button>
    </figure>
  );
}
