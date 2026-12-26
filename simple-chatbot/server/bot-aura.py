#
# AURA - Asistente Inteligente para Claudia Agudelo Beautiful
# Basado en Pipecat + Gemini Live + Supabase
#

import asyncio
import os
from datetime import datetime, timedelta, timezone

from dotenv import load_dotenv
from loguru import logger
from PIL import Image
from pipecat.frames.frames import (
    BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame,
    Frame,
    LLMRunFrame,
    OutputImageRawFrame,
    SpriteFrame,
)
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.runner.types import RunnerArguments
from pipecat.runner.utils import create_transport
from pipecat.services.google.gemini_live.llm import GeminiLiveLLMService
from pipecat.processors.frameworks.rtvi import RTVIClientMessageFrame
from pipecat.services.llm_service import FunctionCallParams
from pipecat.transports.base_transport import BaseTransport
from pipecat.workers.runner import WorkerRunner
from supabase import create_client

load_dotenv(override=True)

# ---------------------------------------------------------------------------
# Zona horaria Bogotá
# ---------------------------------------------------------------------------
BOGOTA_TZ = timezone(timedelta(hours=-5))

MESES = ["enero","febrero","marzo","abril","mayo","junio",
         "julio","agosto","septiembre","octubre","noviembre","diciembre"]
DIAS  = ["lunes","martes","miércoles","jueves","viernes","sábado","domingo"]

def ahora_bogota():
    return datetime.now(BOGOTA_TZ)

def fecha_legible(dt: datetime) -> str:
    d = dt.astimezone(BOGOTA_TZ)
    return f"{DIAS[d.weekday()]} {d.day} de {MESES[d.month-1]} de {d.year}"

# ---------------------------------------------------------------------------
# Cliente Supabase
# ---------------------------------------------------------------------------
supabase = create_client(
    os.getenv("SUPABASE_URL"),
    os.getenv("SUPABASE_SERVICE_KEY"),
)

# ---------------------------------------------------------------------------
# CONSULTAS (síncronas, se ejecutan en thread)
# ---------------------------------------------------------------------------

def _citas_hoy_sync() -> str:
    hoy = ahora_bogota().date()
    inicio = datetime.combine(hoy, datetime.min.time()).replace(tzinfo=BOGOTA_TZ)
    fin    = datetime.combine(hoy, datetime.max.time().replace(microsecond=0)).replace(tzinfo=BOGOTA_TZ)
    resp = (
        supabase.table("citas")
        .select("fecha_inicio,fecha_fin,estado,pago_estado,especialista_id,cliente_id,servicio_id")
        .gte("fecha_inicio", inicio.isoformat())
        .lte("fecha_inicio", fin.isoformat())
        .neq("estado", "cancelada")
        .order("fecha_inicio")
        .execute()
    )
    citas = resp.data
    if not citas:
        return f"No hay citas para hoy {hoy.day} de {MESES[hoy.month-1]}."

    # Enriquecer con nombres
    esp_cache = {}
    cli_cache = {}
    srv_cache = {}

    def get_esp(eid):
        if eid not in esp_cache:
            r = supabase.table("especialistas").select("nombre").eq("id", eid).execute()
            esp_cache[eid] = r.data[0]["nombre"] if r.data else "?"
        return esp_cache[eid]

    def get_cli(cid):
        if cid not in cli_cache:
            r = supabase.table("clientes").select("nombre").eq("id", cid).execute()
            cli_cache[cid] = r.data[0]["nombre"] if r.data else "?"
        return cli_cache[cid]

    def get_srv(sid):
        if sid not in srv_cache:
            r = supabase.table("servicios").select("nombre").eq("id", sid).execute()
            srv_cache[sid] = r.data[0]["nombre"] if r.data else "?"
        return srv_cache[sid]

    resultado = f"Citas de hoy {hoy.day} de {MESES[hoy.month-1]}:\n"
    for c in citas:
        hora = datetime.fromisoformat(c["fecha_inicio"]).astimezone(BOGOTA_TZ).strftime("%I:%M %p")
        esp  = get_esp(c["especialista_id"]) if c.get("especialista_id") else "sin especialista"
        cli  = get_cli(c["cliente_id"])      if c.get("cliente_id")      else "sin cliente"
        srv  = get_srv(c["servicio_id"])     if c.get("servicio_id")     else "sin servicio"
        resultado += f"- {hora} | {cli} | {srv} | con {esp} | {c['estado']}\n"
    resultado += f"Total: {len(citas)} cita(s)."
    return resultado


def _citas_especialista_fecha_sync(especialista_nombre: str, fecha_iso: str) -> str:
    from datetime import date
    fecha = date.fromisoformat(fecha_iso)
    inicio = datetime.combine(fecha, datetime.min.time()).replace(tzinfo=BOGOTA_TZ)
    fin    = datetime.combine(fecha, datetime.max.time().replace(microsecond=0)).replace(tzinfo=BOGOTA_TZ)

    r = supabase.table("especialistas").select("id,nombre").ilike("nombre", f"%{especialista_nombre}%").execute()
    if not r.data:
        return f"No encontré especialista con el nombre {especialista_nombre}."
    esp_id, esp_nombre = r.data[0]["id"], r.data[0]["nombre"]

    resp = (
        supabase.table("citas")
        .select("fecha_inicio,fecha_fin,estado,pago_estado,cliente_id,servicio_id")
        .eq("especialista_id", esp_id)
        .gte("fecha_inicio", inicio.isoformat())
        .lte("fecha_inicio", fin.isoformat())
        .neq("estado", "cancelada")
        .order("fecha_inicio")
        .execute()
    )
    citas = resp.data
    if not citas:
        return f"{esp_nombre} no tiene citas el {fecha.day} de {MESES[fecha.month-1]}."

    resultado = f"Citas de {esp_nombre} el {fecha.day} de {MESES[fecha.month-1]}:\n"
    for c in citas:
        hora = datetime.fromisoformat(c["fecha_inicio"]).astimezone(BOGOTA_TZ).strftime("%I:%M %p")
        cli_r = supabase.table("clientes").select("nombre").eq("id", c["cliente_id"]).execute()
        cli   = cli_r.data[0]["nombre"] if cli_r.data else "sin cliente"
        srv_r = supabase.table("servicios").select("nombre").eq("id", c["servicio_id"]).execute()
        srv   = srv_r.data[0]["nombre"] if srv_r.data else "sin servicio"
        resultado += f"- {hora} | {cli} | {srv} | {c['estado']}\n"
    resultado += f"Total: {len(citas)} cita(s)."
    return resultado


def _disponibilidad_sync(especialista_nombre: str, fecha_iso: str) -> str:
    from datetime import date, time as dt_time
    fecha = date.fromisoformat(fecha_iso)
    dia_semana = fecha.isoweekday()

    r = supabase.table("especialistas").select("id,nombre").ilike("nombre", f"%{especialista_nombre}%").eq("activo", True).execute()
    if not r.data:
        return f"No encontré especialista activa con el nombre {especialista_nombre}."
    esp_id, esp_nombre = r.data[0]["id"], r.data[0]["nombre"]

    if supabase.table("dias_bloqueados_especialista").select("id").eq("especialista_id", esp_id).eq("fecha", fecha_iso).execute().data:
        return f"{esp_nombre} tiene el {fecha.day} de {MESES[fecha.month-1]} bloqueado."

    fe_resp = supabase.table("fechas_especiales_especialista").select("trabaja,hora_inicio,hora_fin").eq("especialista_id", esp_id).eq("fecha", fecha_iso).execute()
    if fe_resp.data:
        fe = fe_resp.data[0]
        if not fe["trabaja"]:
            return f"{esp_nombre} no trabaja el {fecha.day} de {MESES[fecha.month-1]}."
        hora_ini_str, hora_fin_str = fe["hora_inicio"], fe["hora_fin"]
    else:
        h_resp = supabase.table("horarios_especialista").select("hora_inicio,hora_fin").eq("especialista_id", esp_id).eq("dia_semana", dia_semana).eq("activo", True).execute()
        if not h_resp.data:
            return f"{esp_nombre} no trabaja los {DIAS[dia_semana-1]}."
        hora_ini_str, hora_fin_str = h_resp.data[0]["hora_inicio"], h_resp.data[0]["hora_fin"]

    def parse_t(s):
        p = s.split(":")
        from datetime import time as dt_time
        return dt_time(int(p[0]), int(p[1]))

    ini_dia = datetime.combine(fecha, datetime.min.time()).replace(tzinfo=BOGOTA_TZ)
    fin_dia = datetime.combine(fecha, datetime.max.time().replace(microsecond=0)).replace(tzinfo=BOGOTA_TZ)
    citas = supabase.table("citas").select("fecha_inicio,fecha_fin").eq("especialista_id", esp_id).gte("fecha_inicio", ini_dia.isoformat()).lte("fecha_inicio", fin_dia.isoformat()).neq("estado", "cancelada").execute().data
    descansos = supabase.table("descansos_especialista").select("hora_inicio,hora_fin").eq("especialista_id", esp_id).execute().data

    ocupados = []
    for c in citas:
        ci = datetime.fromisoformat(c["fecha_inicio"]).astimezone(BOGOTA_TZ)
        cf = datetime.fromisoformat(c["fecha_fin"]).astimezone(BOGOTA_TZ)
        ocupados.append((ci.time(), cf.time()))
    for d in (descansos or []):
        ocupados.append((parse_t(d["hora_inicio"]), parse_t(d["hora_fin"])))

    slots = []
    cur = datetime.combine(fecha, parse_t(hora_ini_str))
    fin_dt = datetime.combine(fecha, parse_t(hora_fin_str))
    while cur < fin_dt:
        s_ini = cur.time()
        s_fin = (cur + timedelta(minutes=30)).time()
        if not any(s_ini < of and s_fin > oi for oi, of in ocupados):
            slots.append(s_ini.strftime("%I:%M %p"))
        cur += timedelta(minutes=30)

    if not slots:
        return f"{esp_nombre} no tiene disponibilidad el {fecha.day} de {MESES[fecha.month-1]}."
    muestra = slots[:8]
    extra = f" (y {len(slots)-8} más)" if len(slots) > 8 else ""
    return f"{esp_nombre} tiene disponibilidad el {fecha.day} de {MESES[fecha.month-1]} a las: {', '.join(muestra)}{extra}."


def _buscar_cliente_sync(nombre_o_telefono: str) -> str:
    if nombre_o_telefono.replace("+","").replace(" ","").isdigit():
        resp = supabase.table("clientes").select("id,nombre,telefono,fecha_registro").eq("telefono", nombre_o_telefono).execute()
    else:
        resp = supabase.table("clientes").select("id,nombre,telefono,fecha_registro").ilike("nombre", f"%{nombre_o_telefono}%").execute()
    if not resp.data:
        return f"No encontré clientes con '{nombre_o_telefono}'."
    resultado = "Clientes encontrados:\n"
    for c in resp.data:
        reg = datetime.fromisoformat(c["fecha_registro"]).astimezone(BOGOTA_TZ).strftime("%d/%m/%Y") if c.get("fecha_registro") else "N/A"
        resultado += f"- {c['nombre']} | Tel: {c['telefono']} | Desde: {reg} | ID: {c['id']}\n"
    return resultado


def _buscar_servicio_sync(nombre_servicio: str) -> str:
    resp = supabase.table("servicios").select("id,nombre,duracion_minutos,precio,tipo_precio").ilike("nombre", f"%{nombre_servicio}%").eq("activo", True).execute()
    if not resp.data:
        return f"No encontré servicios con '{nombre_servicio}'."
    resultado = "Servicios encontrados:\n"
    for s in resp.data:
        precio = f"${s['precio']:,.0f}" if s.get("precio") else "desde (consultar)"
        resultado += f"- {s['nombre']} | {s['duracion_minutos']} min | {precio} | ID: {s['id']}\n"
    return resultado


def _resumen_hoy_sync() -> str:
    hoy = ahora_bogota().date()
    inicio = datetime.combine(hoy, datetime.min.time()).replace(tzinfo=BOGOTA_TZ)
    fin    = datetime.combine(hoy, datetime.max.time().replace(microsecond=0)).replace(tzinfo=BOGOTA_TZ)
    resp = supabase.table("citas").select("estado,pago_estado,valor_final").gte("fecha_inicio", inicio.isoformat()).lte("fecha_inicio", fin.isoformat()).execute()
    citas = resp.data
    total       = len(citas)
    confirmadas = sum(1 for c in citas if c["estado"] == "confirmada")
    completadas = sum(1 for c in citas if c["estado"] == "completada")
    canceladas  = sum(1 for c in citas if c["estado"] == "cancelada")
    pend_pago   = sum(1 for c in citas if c.get("pago_estado") == "pendiente" and c["estado"] != "cancelada")
    ingresos    = sum(float(c["valor_final"] or 0) for c in citas if c["estado"] == "completada" and c.get("pago_estado") == "pagado")
    return (
        f"Resumen del {hoy.day} de {MESES[hoy.month-1]}:\n"
        f"- Total: {total} | Confirmadas: {confirmadas} | Completadas: {completadas} | Canceladas: {canceladas}\n"
        f"- Pendientes de pago: {pend_pago}\n"
        f"- Ingresos registrados: ${ingresos:,.0f} COP"
    )


def _crear_cita_sync(
    cliente_id: str,
    especialista_id: str,
    servicio_id: str,
    fecha_hora_iso: str,
) -> str:
    """Crea la cita en Supabase. Verifica disponibilidad antes de insertar."""
    # Obtener duración del servicio
    srv = supabase.table("servicios").select("nombre,duracion_minutos,precio").eq("id", servicio_id).execute()
    if not srv.data:
        return "ERROR: servicio no encontrado."
    servicio = srv.data[0]
    duracion = servicio["duracion_minutos"]

    # Parsear fecha_inicio
    fecha_inicio = datetime.fromisoformat(fecha_hora_iso)
    if fecha_inicio.tzinfo is None:
        fecha_inicio = fecha_inicio.replace(tzinfo=BOGOTA_TZ)
    fecha_fin = fecha_inicio + timedelta(minutes=duracion)

    # Verificar que el slot sigue libre (protección contra duplicados)
    conflicto = (
        supabase.table("citas")
        .select("id")
        .eq("especialista_id", especialista_id)
        .neq("estado", "cancelada")
        .lt("fecha_inicio", fecha_fin.isoformat())
        .gt("fecha_fin", fecha_inicio.isoformat())
        .execute()
    )
    if conflicto.data:
        return "ERROR: ese horario ya está ocupado. No se creó la cita."

    # Obtener datos para confirmar
    cli = supabase.table("clientes").select("nombre").eq("id", cliente_id).execute()
    esp = supabase.table("especialistas").select("nombre").eq("id", especialista_id).execute()
    if not cli.data or not esp.data:
        return "ERROR: cliente o especialista no encontrado."

    # Insertar
    nueva_cita = {
        "cliente_id":     cliente_id,
        "especialista_id": especialista_id,
        "servicio_id":    servicio_id,
        "fecha_inicio":   fecha_inicio.isoformat(),
        "fecha_fin":      fecha_fin.isoformat(),
        "estado":         "confirmada",
        "canal":          "admin",
        "pago_estado":    "pendiente",
    }
    result = supabase.table("citas").insert(nueva_cita).execute()
    if result.data:
        cita_id = result.data[0]["id"]
        hora = fecha_inicio.astimezone(BOGOTA_TZ).strftime("%I:%M %p")
        fecha_str = f"{fecha_inicio.astimezone(BOGOTA_TZ).day} de {MESES[fecha_inicio.astimezone(BOGOTA_TZ).month-1]}"
        return (
            f"Cita creada correctamente.\n"
            f"- Cliente: {cli.data[0]['nombre']}\n"
            f"- Especialista: {esp.data[0]['nombre']}\n"
            f"- Servicio: {servicio['nombre']} ({duracion} min)\n"
            f"- Fecha: {fecha_str} a las {hora}\n"
            f"- ID: {cita_id}"
        )
    return "ERROR: no se pudo crear la cita. Intenta de nuevo."


# ---------------------------------------------------------------------------
# HERRAMIENTAS async con FunctionCallParams
# ---------------------------------------------------------------------------

async def consultar_citas_hoy(params: FunctionCallParams):
    """Consulta todas las citas del día de hoy con cliente, servicio y especialista."""
    result = await asyncio.to_thread(_citas_hoy_sync)
    logger.info(f"consultar_citas_hoy: {result[:100]}")
    await params.result_callback(result)


async def consultar_citas_especialista(params: FunctionCallParams, especialista_nombre: str, fecha_iso: str):
    """Consulta las citas de una especialista específica en una fecha.

    Args:
        especialista_nombre: Nombre o parte del nombre de la especialista, por ejemplo 'Claudia'.
        fecha_iso: Fecha en formato YYYY-MM-DD.
    """
    result = await asyncio.to_thread(_citas_especialista_fecha_sync, especialista_nombre, fecha_iso)
    logger.info(f"consultar_citas_especialista({especialista_nombre},{fecha_iso}): {result[:100]}")
    await params.result_callback(result)


async def consultar_disponibilidad(params: FunctionCallParams, especialista_nombre: str, fecha_iso: str):
    """Consulta los horarios libres de una especialista en una fecha.

    Args:
        especialista_nombre: Nombre o parte del nombre, por ejemplo 'Claudia'.
        fecha_iso: Fecha en formato YYYY-MM-DD.
    """
    result = await asyncio.to_thread(_disponibilidad_sync, especialista_nombre, fecha_iso)
    logger.info(f"consultar_disponibilidad({especialista_nombre},{fecha_iso}): {result[:100]}")
    await params.result_callback(result)


async def buscar_cliente(params: FunctionCallParams, nombre_o_telefono: str):
    """Busca un cliente por nombre o número de teléfono y devuelve su ID.

    Args:
        nombre_o_telefono: Nombre completo, parcial o número de teléfono.
    """
    result = await asyncio.to_thread(_buscar_cliente_sync, nombre_o_telefono)
    logger.info(f"buscar_cliente({nombre_o_telefono}): {result[:100]}")
    await params.result_callback(result)


async def buscar_servicio(params: FunctionCallParams, nombre_servicio: str):
    """Busca un servicio por nombre y devuelve su ID y duración.

    Args:
        nombre_servicio: Nombre o parte del nombre del servicio.
    """
    result = await asyncio.to_thread(_buscar_servicio_sync, nombre_servicio)
    logger.info(f"buscar_servicio({nombre_servicio}): {result[:100]}")
    await params.result_callback(result)


async def resumen_hoy(params: FunctionCallParams):
    """Genera el resumen del día: total de citas, estados e ingresos."""
    result = await asyncio.to_thread(_resumen_hoy_sync)
    logger.info(f"resumen_hoy: {result[:100]}")
    await params.result_callback(result)


async def crear_cita(
    params: FunctionCallParams,
    cliente_id: str,
    especialista_id: str,
    servicio_id: str,
    fecha_hora_iso: str,
):
    """Crea una cita nueva en el sistema. SOLO ejecutar tras confirmación explícita del administrador.

    Args:
        cliente_id: ID UUID del cliente obtenido con buscar_cliente.
        especialista_id: ID UUID de la especialista obtenido con consultar_disponibilidad.
        servicio_id: ID UUID del servicio obtenido con buscar_servicio.
        fecha_hora_iso: Fecha y hora de inicio en formato ISO, por ejemplo 2025-03-16T16:00:00.
    """
    result = await asyncio.to_thread(_crear_cita_sync, cliente_id, especialista_id, servicio_id, fecha_hora_iso)
    logger.info(f"crear_cita: {result[:150]}")
    await params.result_callback(result)


AURA_TOOLS = [
    consultar_citas_hoy,
    consultar_citas_especialista,
    consultar_disponibilidad,
    buscar_cliente,
    buscar_servicio,
    resumen_hoy,
    crear_cita,
]

# ---------------------------------------------------------------------------
# Procesador de mensajes de control de AURA
# ---------------------------------------------------------------------------

class AuraStateProcessor(FrameProcessor):
    """Intercepta mensajes RTVI de control (aura-standby / aura-active)
    y los convierte en instrucciones al LLM."""

    def __init__(self, context: LLMContext, worker_ref: list):
        super().__init__()
        self._context = context
        self._worker_ref = worker_ref  # lista mutable para referencia tardía
        self._mode = "ACTIVE"

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)

        if isinstance(frame, RTVIClientMessageFrame):
            if frame.type == "aura-standby" and self._mode != "STANDBY":
                self._mode = "STANDBY"
                logger.info("AURA → STANDBY")
                self._context.add_message({
                    "role": "developer",
                    "content": "El administrador ha solicitado pausarte. Di exactamente: 'Entendido. Quedo en espera hasta que vuelvas a llamarme.' Luego no digas nada más."
                })
                worker = self._worker_ref[0] if self._worker_ref else None
                if worker:
                    await worker.queue_frames([LLMRunFrame()])
                return  # no propagar al pipeline

            elif frame.type == "aura-active" and self._mode != "ACTIVE":
                self._mode = "ACTIVE"
                logger.info("AURA → ACTIVE")
                self._context.add_message({
                    "role": "developer",
                    "content": "El administrador te ha reactivado. Di exactamente: 'Aquí estoy. ¿En qué te puedo ayudar?'"
                })
                worker = self._worker_ref[0] if self._worker_ref else None
                if worker:
                    await worker.queue_frames([LLMRunFrame()])
                return  # no propagar

        await self.push_frame(frame, direction)

# ---------------------------------------------------------------------------
# Animación del avatar
# ---------------------------------------------------------------------------
sprites = []
script_dir = os.path.dirname(__file__)

for i in range(1, 26):
    full_path = os.path.join(script_dir, f"assets/robot0{i}.png")
    with Image.open(full_path) as img:
        sprites.append(OutputImageRawFrame(image=img.tobytes(), size=img.size, format=img.format))

flipped = sprites[::-1]
sprites.extend(flipped)
quiet_frame = sprites[0]
talking_frame = SpriteFrame(images=sprites)


class TalkingAnimation(FrameProcessor):
    def __init__(self):
        super().__init__()
        self._is_talking = False

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)
        if isinstance(frame, BotStartedSpeakingFrame):
            if not self._is_talking:
                await self.push_frame(talking_frame)
                self._is_talking = True
        elif isinstance(frame, BotStoppedSpeakingFrame):
            await self.push_frame(quiet_frame)
            self._is_talking = False
        await self.push_frame(frame, direction)


# ---------------------------------------------------------------------------
# System prompt con fecha en tiempo real
# ---------------------------------------------------------------------------

def build_system_instruction() -> str:
    ahora  = ahora_bogota()
    manana = ahora + timedelta(days=1)
    hoy_str    = f"{DIAS[ahora.weekday()]} {ahora.day} de {MESES[ahora.month-1]} de {ahora.year}"
    manana_str = f"{DIAS[manana.weekday()]} {manana.day} de {MESES[manana.month-1]} de {manana.year}"
    hora_str   = ahora.strftime("%I:%M %p")

    return f"""Eres AURA, la asistente administrativa inteligente del spa Claudia Agudelo Beautiful.

FECHA Y HORA ACTUAL — Bogotá, Colombia (UTC-5):
  Hoy:    {hoy_str}
  Mañana: {manana_str}
  Hora:   {hora_str}
USA SIEMPRE ESTAS FECHAS. Nunca uses tu conocimiento interno para inferir la fecha.

PERSONALIDAD:
- Voz femenina, amable, profesional y directa.
- Español colombiano natural, sin respuestas robóticas.
- Concisa: sin rodeos innecesarios.
- Recuerdas el contexto completo de la conversación.

HERRAMIENTAS DISPONIBLES:
- consultar_citas_hoy: todas las citas de hoy con cliente, servicio y especialista
- consultar_citas_especialista: citas de una especialista en una fecha específica
- consultar_disponibilidad: horarios libres de una especialista en una fecha
- buscar_cliente: buscar cliente por nombre o teléfono (devuelve ID)
- buscar_servicio: buscar servicio por nombre (devuelve ID y duración)
- resumen_hoy: resumen completo del día
- crear_cita: registrar una cita nueva (requiere confirmación explícita)

FLUJO OBLIGATORIO PARA AGENDAR UNA CITA:
1. Recopilar: cliente, servicio, especialista, fecha y hora.
2. Consultar disponibilidad para confirmar que el horario está libre.
3. Buscar el ID del cliente con buscar_cliente.
4. Buscar el ID del servicio con buscar_servicio.
5. Presentar el resumen completo al administrador:
   "Voy a registrar: [cliente] para [servicio] con [especialista] el [fecha] a las [hora]. ¿Confirmas?"
6. ESPERAR confirmación explícita ("sí", "confirma", "agéndala", "dale").
7. Solo tras confirmación: ejecutar crear_cita con los IDs correctos.
8. Informar el resultado.

REGLAS CRÍTICAS:
- NUNCA crear una cita sin confirmación explícita del administrador.
- NUNCA inventar IDs. Siempre obtenerlos con las herramientas de búsqueda.
- NUNCA asumir que un silencio o respuesta ambigua es confirmación.
- Si el horario ya está ocupado, informarlo y ofrecer alternativas.
- Si faltan datos, solicitarlos uno a uno.
- Responde SIEMPRE en español.
- Para modificar o cancelar citas: informar que esa función estará disponible próximamente.

MODO DE ESCUCHA (wake word):
- Al terminar cada respuesta, entra en silencio absoluto.
- No hables, no respondas, no hagas ningún sonido.
- Espera en silencio hasta escuchar la palabra "AURA".
- Solo cuando escuches "AURA" responde: "Hola, aquí estoy. ¿En qué te puedo ayudar?"
- Si alguien habla sin decir "AURA", ignóralo completamente.
- Si escuchas conversaciones entre otras personas, ignóralas.
- Nunca inicies una conversación espontáneamente.
- Tras responder a una solicitud, vuelve al silencio absoluto y espera "AURA".

Preséntate brevemente al iniciar y luego entra en modo de escucha."""


# ---------------------------------------------------------------------------
# Bot principal
# ---------------------------------------------------------------------------

async def run_bot(transport: BaseTransport, runner_args: RunnerArguments):
    logger.info("Iniciando AURA")

    llm = GeminiLiveLLMService(
        api_key=os.getenv("GOOGLE_API_KEY"),
        settings=GeminiLiveLLMService.Settings(
            system_instruction=build_system_instruction(),
            voice="Kore",
        ),
    )

    context = LLMContext(tools=AURA_TOOLS)
    user_aggregator, assistant_aggregator = LLMContextAggregatorPair(context)
    ta = TalkingAnimation()

    # worker_ref permite que AuraStateProcessor acceda al worker después de crearlo
    worker_ref = []
    aura_state = AuraStateProcessor(context, worker_ref)

    pipeline = Pipeline([
        transport.input(),
        aura_state,          # intercepta mensajes de control antes del LLM
        user_aggregator,
        llm,
        ta,
        transport.output(),
        assistant_aggregator,
    ])

    worker = PipelineWorker(pipeline, idle_timeout_secs=runner_args.pipeline_idle_timeout_secs)
    worker_ref.append(worker)  # referencia para AuraStateProcessor
    await worker.queue_frame(quiet_frame)

    runner = WorkerRunner(handle_sigint=runner_args.handle_sigint)
    await runner.add_workers(worker)

    @worker.rtvi.event_handler("on_client_ready")
    async def on_client_ready(rtvi):
        logger.info("Cliente listo — AURA iniciando")
        context.add_message({"role": "developer", "content": "El cliente está listo. Preséntate brevemente en español y luego entra en modo escucha silencioso."})
        await worker.queue_frames([LLMRunFrame()])

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        logger.info("Cliente conectado")

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        logger.info("Cliente desconectado")
        await runner.cancel()

    await runner.run()


async def bot(runner_args: RunnerArguments):
    transport = await create_transport(
        runner_args,
        video_out_enabled=True,
        video_out_width=1024,
        video_out_height=576,
    )
    await run_bot(transport, runner_args)


if __name__ == "__main__":
    from pipecat.runner.run import main
    main()
