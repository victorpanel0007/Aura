"use client";

import { usePipecatClient, usePipecatClientTransportState } from "@pipecat-ai/client-react";
import { MicOffIcon, MicIcon } from "lucide-react";
import { useState, useEffect } from "react";
import { Button } from "@/components/ui/button";

/**
 * Botón PAUSAR / REACTIVAR de AURA.
 * - En STANDBY: silencia el micrófono local y envía aura-standby al bot.
 * - En ACTIVE:  reactiva el micrófono y envía aura-active al bot.
 * Solo visible cuando la sesión está conectada (connected / ready).
 */
export function AuraControls() {
  const client = usePipecatClient();
  const transportState = usePipecatClientTransportState();
  const [standby, setStandby] = useState(false);

  const isConnected = transportState === "connected" || transportState === "ready";

  // Resetear estado al desconectar
  useEffect(() => {
    if (!isConnected) setStandby(false);
  }, [isConnected]);

  if (!isConnected) return null;

  const handleToggle = async () => {
    if (!client) return;
    if (standby) {
      // Reactivar
      try {
        await client.enableMic(true);
        client.sendClientMessage({ label: "rtvi-ai", type: "aura-active" });
      } catch (e) {
        console.error("Error reactivando micrófono:", e);
      }
      setStandby(false);
    } else {
      // Pausar — el bot responderá verbalmente antes de entrar en standby
      try {
        client.sendClientMessage({ label: "rtvi-ai", type: "aura-standby" });
        // Esperar 3 segundos para que el bot termine de decir "Quedo en espera"
        setTimeout(async () => {
          try { await client.enableMic(false); } catch {}
        }, 3000);
      } catch (e) {
        console.error("Error enviando standby:", e);
      }
      setStandby(true);
    }
  };

  return (
    <Button
      size="lg"
      variant={standby ? "outline" : "secondary"}
      onClick={handleToggle}
      title={standby ? "Reactivar AURA (OYE AURA)" : "Pausar AURA"}
      className={standby
        ? "border-yellow-500/40 bg-yellow-500/10 text-yellow-500 hover:bg-yellow-500/20"
        : ""}
    >
      {standby ? <MicOffIcon className="mr-2 size-4" /> : <MicIcon className="mr-2 size-4" />}
      {standby ? "AURA en espera" : "Pausar AURA"}
    </Button>
  );
}
