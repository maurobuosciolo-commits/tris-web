# TRIS — Web Edition

Versione web completa del gioco TRIS, separata dal repository desktop Python (`TRIS.py`).

## Funzionalità principali
- **Grafica 3D su Canvas** con tema scuro e personalizzazione dei colori di **X** e **O** (incluso *Verde Fluorescente*).
- **Modalità offline:**
  - **vs CPU** con 4 livelli di difficoltà (*Facile*, *Medio*, *Difficile*, *Estremo* con ~5% di probabilità di vittoria).
  - **2 Giocatori** in locale sullo stesso dispositivo.
- **Modalità online:**
  - **Online (Casual)** con matchmaking in tempo reale.
  - **Competitiva** con ID univoco (`USR-...`), barra di avanzamento **0–100%** (10 vittorie consecutive = *Leggenda*), reset su sconfitta e classifica live.

## Struttura del progetto
```text
tris-web/
├── frontend/
│   └── code.html          # Interfaccia web HTML/CSS/JS
├── server/
│   ├── code.py            # Backend WebSocket (matchmaking, stanze, classifica)
│   └── requirements.txt   # Dipendenze Python del server
└── README.md
