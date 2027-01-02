import { useEffect, useRef, useState } from 'react';
import { useParams } from 'react-router-dom';
import { api } from '../api/client';
import { downloadExport, oneCall, pageAfterFailure, pageOf } from '../api/exports';
import type { ExportJob } from '../api/types';
import { useAuth } from '../auth/AuthContext';
import { ExportFileBody } from '../components/ExportFileBody';

/** `/exports/:id`: where the link of an export leads when it needs a sign-in. The file goes down on a
  * click alone: a browser that restores its tabs opens this page again, and must download nothing. */
export default function ExportFile() {
  const { id = '' } = useParams();
  // By its id: another export's address starts from nothing.
  return <OneExport key={id} id={id} />;
}

function OneExport({ id }: { id: string }) {
  const { username, tenant, logout } = useAuth();
  const [page, setPage] = useState(() => pageOf(null));
  const [busy, setBusy] = useState<string | null>(null);
  const [asked, setAsked] = useState(0);
  const run = useRef(oneCall(setBusy));

  useEffect(() => {
    let shown = true;
    setPage(p => ({ ...p, error: null }));
    api.getExport(id).then(
      r => { if (shown) setPage(pageOf(r.job)); },
      e => { if (shown) setPage(p => pageAfterFailure(p, e)); },
    );
    return () => { shown = false; };
  }, [id, asked]);

  function download(j: ExportJob) {
    void run.current('download', async () => {
      setPage(p => ({ ...p, error: null }));
      try {
        await downloadExport(j, api, url => window.location.assign(url));
      } catch (e) {
        setPage(p => pageAfterFailure(p, e));
      }
    });
  }

  return (
    <ExportFileBody
      {...page} busy={busy !== null} username={username ?? ''} tenant={tenant}
      onRead={() => setAsked(n => n + 1)} onDownload={download} onSignOut={() => void logout()}
    />
  );
}
