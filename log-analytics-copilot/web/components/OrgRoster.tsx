"use client";

import { agentColor, agentName, agentShort } from "@/lib/types";
import type { RosterBucket } from "@/lib/sim";

type Props = {
  ownerId: string;
  roster: RosterBucket[];
};

export default function OrgRoster({ ownerId, roster }: Props) {
  const talked = roster.filter((r) => r.status === "talked");
  const notTalked = roster.filter((r) => r.status === "not_talked");

  return (
    <div className="org-roster">
      <section>
        <h3 className="org-h">Owner</h3>
        <div className="drow">
          <div className="badge" style={{ background: agentColor(ownerId) }}>
            {agentShort(ownerId)}
          </div>
          <div>
            <div className="name">{agentName(ownerId)}</div>
            <div className="why">Drives this ticket</div>
          </div>
          <div className="pill">owner</div>
        </div>
      </section>

      <section>
        <h3 className="org-h">Talked to · {talked.length}</h3>
        {talked.length === 0 ? (
          <p className="empty">No peer consults yet.</p>
        ) : (
          talked.map((r) => (
            <div className="drow" key={`t-${r.id}`}>
              <div className="badge" style={{ background: agentColor(r.id) }}>
                {agentShort(r.id)}
              </div>
              <div>
                <div className="name">{agentName(r.id)}</div>
                <div className="why">{r.reason}</div>
              </div>
              <div className="pill">consult</div>
            </div>
          ))
        )}
      </section>

      <section>
        <h3 className="org-h">Not talked to · {notTalked.length}</h3>
        <p className="org-note">
          Still in the Kafka org — considered, then skipped (or waiting).
        </p>
        {notTalked.map((r) => (
          <div className="drow dim" key={`n-${r.id}`}>
            <div className="badge" style={{ background: agentColor(r.id) }}>
              {agentShort(r.id)}
            </div>
            <div>
              <div className="name">{agentName(r.id)}</div>
              <div className="why">{r.reason}</div>
            </div>
            <div className="pill skip">skip</div>
          </div>
        ))}
      </section>
    </div>
  );
}
