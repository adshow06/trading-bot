# -*- coding: utf-8 -*-
"""
Serveur FastAPI WebSocket
- Reçoit les trades JSON depuis C#
- Stocke en live dans un DataFrame pandas
- Calcule les mêmes stats que ton script CSV 
"""

import json
import pandas as pd
import numpy as np
#import matplotlib.pyplot as plt
from fastapi.responses import PlainTextResponse
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

app = FastAPI()

@app.get("/")
def root():
    return {"ok": True}

# ------------------------------------------------------------
# 1) DataFrame live : colonnes attendues côté C#
# ------------------------------------------------------------
COLUMNS = [
    "ClientId", "TradeId", "Actif", "Sens", "Volume",
    "EntryPrice", "ExitPrice", "Spread", "SL", "TP", "ModifSL",
    "EntryHoro", "ExitHoro", "ExitCom", "PnL", "Duration"
]

df_live = pd.DataFrame(columns=COLUMNS)

jours_ordre = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


# ------------------------------------------------------------
# 2) Fonction utilitaire : loss streak
#    -> renvoie pour chaque trade "combien de pertes consécutives avant ce trade"
# ------------------------------------------------------------
def calcul_loss_streak(win_series: pd.Series) -> pd.Series:
    streak = 0
    result = []
    for w in win_series:
        result.append(streak)
        if w == 0:
            streak += 1
        else:
            streak = 0
    return pd.Series(result, index=win_series.index)


# ------------------------------------------------------------
# 3) Préparation des données (types + colonnes dérivées)
# ------------------------------------------------------------
def prepare_df(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()

    # --- Types de base ---
    df["ClientId"] = df["ClientId"].astype(str)
    df["TradeId"] = pd.to_numeric(df["TradeId"], errors="coerce")
    df["PnL"] = pd.to_numeric(df["PnL"], errors="coerce")
    df["Volume"] = pd.to_numeric(df["Volume"], errors="coerce")
    df["Spread"] = pd.to_numeric(df["Spread"], errors="coerce")

    # Dates : on choisit ExitHoro comme timestamp principal (PnL final à la sortie)
    df["ExitHoro"] = pd.to_datetime(df["ExitHoro"], errors="coerce")
    df["EntryHoro"] = pd.to_datetime(df["EntryHoro"], errors="coerce")

    # ModifSL (C#) remplace "Modif SL" (CSV)
    # ModifSL peut être null -> on met 0
    df["ModifSL"] = pd.to_numeric(df["ModifSL"], errors="coerce").fillna(0)

    # --- Colonnes de travail (équivalentes à ton script CSV) ---
    df["client_id"] = df["ClientId"]                      # remplace l’extraction depuis "Trade ID"
    df["win"] = (df["PnL"] > 0).astype(int)

    df["hour"] = df["ExitHoro"].dt.hour
    df["weekday"] = df["ExitHoro"].dt.day_name()

    # Tri chronologique par client (comme ton CSV)
    df = df.sort_values(["client_id", "ExitHoro"])

    return df


# ------------------------------------------------------------
# 4) Calcul des stats globales par client (version complète)
#    -> reproduit ton gros script, mais sur df_live
# ------------------------------------------------------------
def compute_stats(df_raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Retourne:
    - stats : DataFrame index=client_id
    - df    : df préparé enrichi (loss streak, pnl_cum, drawdown, etc.)
    """
    df = prepare_df(df_raw)

    if df.empty:
        return pd.DataFrame(), df

    # ================== STATS DE BASE PAR CLIENT ==================
    stats = df.groupby("client_id")["PnL"].agg(["sum", "mean", "count"])

    # Winrate
    winrate = df.groupby("client_id")["win"].mean() * 100
    stats["winrate (%)"] = winrate

    # Loss streak
    df["loss_streak_before"] = (
        df.groupby("client_id")["win"]
          .apply(calcul_loss_streak)
          .reset_index(level=0, drop=True)
    )

    # ================== DRAWDOWN ==================
    df["pnl_cum"] = df.groupby("client_id")["PnL"].cumsum()
    df["pnl_peak"] = df.groupby("client_id")["pnl_cum"].cummax()
    df["drawdown"] = df["pnl_cum"] - df["pnl_peak"]
    stats["max_drawdown"] = df.groupby("client_id")["drawdown"].min()

    # ================== GAIN / PERTE MOYENNE ==================
    moy_gain = df[df["PnL"] > 0].groupby("client_id")["PnL"].mean()
    moy_perte = df[df["PnL"] < 0].groupby("client_id")["PnL"].mean()
    stats["avg_gain_if_win"] = moy_gain
    stats["avg_loss_if_loss"] = moy_perte

    # ================== VOLATILITÉ & SHARPE ==================
    stats["volatilite"] = df.groupby("client_id")["PnL"].std()
    Rf = 0
    stats["Sharpe"] = (stats["mean"] - Rf) / stats["volatilite"]

    # ================== VaR 95% ==================
    stats["VaR_95"] = df.groupby("client_id")["PnL"].quantile(0.05)

    # ================== PROFIT FACTOR ==================
    gains_sum = df[df["PnL"] > 0].groupby("client_id")["PnL"].sum()
    perte_sum = df[df["PnL"] < 0].groupby("client_id")["PnL"].sum()
    stats["profit_factor"] = gains_sum / perte_sum.abs()

    # ================== EXPECTANCY ==================
    p_gain = stats["winrate (%)"] / 100
    p_loss = 1 - p_gain
    stats["expectancy"] = p_gain * stats["avg_gain_if_win"] - p_loss * stats["avg_loss_if_loss"].abs()

    # ================== IMPACT MODIF SL ==================
    df["modif_sl_flag"] = (df["ModifSL"] > 0).astype(int)

    stats["modif_rate (%)"] = df.groupby("client_id")["modif_sl_flag"].mean() * 100
    stats["mean_pnl_modif"] = df[df["modif_sl_flag"] == 1].groupby("client_id")["PnL"].mean()
    stats["mean_pnl_nonmodif"] = df[df["modif_sl_flag"] == 0].groupby("client_id")["PnL"].mean()
    stats["delta_modif"] = stats["mean_pnl_modif"] - stats["mean_pnl_nonmodif"]

    # ================== PSYCHOLOGIE TRADER ==================
    df = df.sort_values(["client_id", "ExitHoro"])

    df["prev_win"] = df.groupby("client_id")["win"].shift(1)
    df["prev_volume"] = df.groupby("client_id")["Volume"].shift(1)

    # Ratio volume après perte
    df.loc[df["prev_win"] == 0, "ratio_after_loss"] = df["Volume"] / df["prev_volume"]
    stats["ratio_after_loss_mean"] = df.groupby("client_id")["ratio_after_loss"].mean()

    # Proba augmenter après perte
    df["increase_after_loss"] = np.nan
    df.loc[(df["prev_win"] == 0) & (df["Volume"] > df["prev_volume"]), "increase_after_loss"] = True
    df.loc[(df["prev_win"] == 0) & (df["Volume"] <= df["prev_volume"]), "increase_after_loss"] = False
    stats["prob_increase_after_loss"] = df.groupby("client_id")["increase_after_loss"].mean()

    # Ratio volume après gain
    df.loc[df["prev_win"] == 1, "ratio_after_win"] = df["Volume"] / df["prev_volume"]
    stats["ratio_after_win_mean"] = df.groupby("client_id")["ratio_after_win"].mean()

    # Proba augmenter après gain
    df["increase_after_win"] = np.nan
    df.loc[(df["prev_win"] == 1) & (df["Volume"] > df["prev_volume"]), "increase_after_win"] = True
    df.loc[(df["prev_win"] == 1) & (df["Volume"] <= df["prev_volume"]), "increase_after_win"] = False
    stats["prob_increase_after_win"] = df.groupby("client_id")["increase_after_win"].mean()

    # ================== PROFIL (AGGRO SCORE) ==================
    vol_stats = df.groupby("client_id")["Volume"].agg(avg_volume="mean", max_volume="max")
    vol_stats["aggro_score"] = vol_stats["max_volume"] / vol_stats["avg_volume"]
    stats["avg_volume"] = vol_stats["avg_volume"]
    stats["max_volume"] = vol_stats["max_volume"]
    stats["aggro_score"] = vol_stats["aggro_score"]

    # ================== BIAIS DIRECTIONNEL ==================
    nb_trades_total = df.groupby("client_id").size()
    nb_long = df[df["Sens"] == "LONG"].groupby("client_id").size().reindex(nb_trades_total.index, fill_value=0)
    long_ratio = nb_long / nb_trades_total

    stats["long_ratio"] = long_ratio
    stats["nb_trades_total"] = nb_trades_total
    stats["nb_trades_long"] = nb_long
    stats["nb_trades_short"] = nb_trades_total - nb_long

    winrate_long = df[df["Sens"] == "LONG"].groupby("client_id")["win"].mean().reindex(stats.index)
    winrate_short = df[df["Sens"] == "SHORT"].groupby("client_id")["win"].mean().reindex(stats.index)

    stats["winrate_long"] = winrate_long * 100
    stats["winrate_short"] = winrate_short * 100

    pnl_long = df[df["Sens"] == "LONG"].groupby("client_id")["PnL"].sum().reindex(stats.index, fill_value=0)
    pnl_short = df[df["Sens"] == "SHORT"].groupby("client_id")["PnL"].sum().reindex(stats.index, fill_value=0)

    stats["pnl_long_total"] = pnl_long
    stats["pnl_short_total"] = pnl_short

    # ================== CONCENTRATION TOP5 ==================
    def concentration_client(d):
        total = d["PnL"].sum()
        if total == 0:
            return np.nan
        top5_sum = d["PnL"].sort_values(ascending=False).head(5).sum()
        return top5_sum / total

    stats["pnl_concentration_top5"] = df.groupby("client_id").apply(concentration_client)

    # ================== WINRATE HALVES ==================
    df = df.sort_values(["client_id", "ExitHoro"])
    df["trade_rank"] = df.groupby("client_id").cumcount()
    df["n_trades_client"] = df.groupby("client_id")["trade_rank"].transform("max") + 1
    df["is_first_half"] = df["trade_rank"] < (df["n_trades_client"] / 2)

    winrate_halves = (
        df.groupby(["client_id", "is_first_half"])["win"]
          .mean()
          .unstack()
    )
    # colonnes : False / True
    winrate_halves = winrate_halves.rename(columns={False: "winrate_second_half", True: "winrate_first_half"}) * 100

    stats["winrate_first_half"] = winrate_halves["winrate_first_half"]
    stats["winrate_second_half"] = winrate_halves["winrate_second_half"]

    # ================== FILTRES BOT2 ==================
    cond_trades = stats["count"] >= 30
    cond_winrate = stats["winrate (%)"] >= 60
    cond_pf = stats["profit_factor"] > 1
    cond_exp = stats["expectancy"] > 0
    stats["bot2_ok"] = cond_trades & cond_winrate & cond_pf & cond_exp

    return stats, df


# ------------------------------------------------------------
# 5) Analyse détaillée client (comme ton analyser_client)
# ------------------------------------------------------------
def analyser_client(stats: pd.DataFrame, df: pd.DataFrame, client_id: str):
    client_id = str(client_id)
    d = df[df["client_id"] == client_id].copy()

    if d.empty:
        print(f"\n=== Client {client_id} : aucun trade trouvé ===")
        return

    print("\n" + "=" * 60)
    print(f"=== Analyse du client {client_id} ===")
    print("=" * 60)

    if client_id in stats.index:
        s = stats.loc[client_id]

        print("\n--- Performance générale ---")
        print(f"PnL total : {s['sum']:.2f}")
        print(f"PnL moyen par trade : {s['mean']:.2f}")
        print(f"Nombre de trades : {int(s['count'])}")
        print(f"Winrate global : {s['winrate (%)']:.2f}%")
        print(f"Winrate 1ère moitié : {s['winrate_first_half']:.2f}%")
        print(f"Winrate 2ème moitié : {s['winrate_second_half']:.2f}%")
        print(f"Expectancy : {s['expectancy']:.2f}")
        print(f"Profit factor : {s['profit_factor']:.2f}")

        print("\n--- Risque & stabilité ---")
        print(f"Volatilité des PnL : {s['volatilite']:.2f}")
        print(f"Max drawdown : {s['max_drawdown']:.2f}")
        print(f"VaR 95% : {s['VaR_95']:.2f}")
        print(f"Sharpe : {s['Sharpe']:.3f}")
        print(f"Concentration PnL (top 5) : {s['pnl_concentration_top5']:.2f}")

        print("\n--- Taille & agressivité ---")
        print(f"Volume moyen : {s['avg_volume']:.2f}")
        print(f"Volume max : {s['max_volume']:.2f}")
        print(f"Aggro score (max/avg) : {s['aggro_score']:.2f}")
        print(f"Gain moyen si gagnant : {s['avg_gain_if_win']:.2f}")
        print(f"Perte moyenne si perdant : {s['avg_loss_if_loss']:.2f}")

        print("\n--- Stop-loss & gestion du risque ---")
        print(f"% de trades avec modif SL : {s['modif_rate (%)']:.2f}%")
        print(f"PnL moyen trades modifiés : {s['mean_pnl_modif']:.2f}")
        print(f"PnL moyen trades non modifiés : {s['mean_pnl_nonmodif']:.2f}")
        print(f"Delta (modif - non modif) : {s['delta_modif']:.2f}")

        print("\n--- Psychologie après perte / gain ---")
        print(f"Ratio volume après PERTE : {s['ratio_after_loss_mean']:.3f}")
        print(f"Proba d'augmenter après PERTE : {s['prob_increase_after_loss']:.3f}")
        print(f"Ratio volume après GAIN : {s['ratio_after_win_mean']:.3f}")
        print(f"Proba d'augmenter après GAIN : {s['prob_increase_after_win']:.3f}")

        print("\n--- Biais directionnel ---")
        print(f"Part de trades LONG : {s['long_ratio'] * 100:.2f}%")
        print(f"Nb de trades : {int(s['nb_trades_total'])} (long {int(s['nb_trades_long'])} / short {int(s['nb_trades_short'])})")
        print(f"Winrate long : {s['winrate_long']:.2f}%")
        print(f"Winrate short : {s['winrate_short']:.2f}%")
        print(f"PnL long total : {s['pnl_long_total']:.2f}")
        print(f"PnL short total : {s['pnl_short_total']:.2f}")

        print("\n--- Synthèse Bot 2 ---")
        print(f"Passe les filtres Bot 2 : {bool(s['bot2_ok'])}")

    # PnL par actif
    print("\nPnL par actif :")
    asset_client = (
        d.groupby("Actif")["PnL"]
         .agg(["count", "mean", "sum"])
         .rename(columns={"count": "nb_trades", "mean": "pnl_moyen", "sum": "pnl_total"})
    )
    asset_client["winrate (%)"] = d.groupby("Actif")["win"].mean() * 100
    print(asset_client.sort_values(by="pnl_total", ascending=False))

    # PnL par heure
    print("\nPnL moyen par heure :")
    print(d.groupby("hour")["PnL"].mean().sort_values(ascending=False))

    # PnL par weekday
    print("\nPnL moyen par jour de la semaine :")
    pnl_weekday_client = d.groupby("weekday")["PnL"].mean().reindex(jours_ordre)
    print(pnl_weekday_client)

    # Proba gain après k pertes
    print("\nProbabilité de gain après k pertes :")
    for k in [1, 2, 3, 5, 10, 15, 20]:
        sous = d[d["loss_streak_before"] == k]
        if sous.empty:
            print(f" - Après {k} pertes : pas assez de données")
        else:
            proba = sous["win"].mean() * 100
            print(f" - Après {k} pertes : {proba:.2f}%")

    # Plot désactivé côté serveur 
    # plt.figure(figsize=(10, 5))
    # plt.plot(d["ExitHoro"], d["pnl_cum"])
    # plt.title(f"Valeur liquidative du client {client_id}")
    # plt.xlabel("Temps")
    # plt.ylabel("Valeur liquidative (PnL cumulé)")
    # plt.grid(True)
    # plt.tight_layout()
    # plt.show()



# ------------------------------------------------------------
# 6) WebSocket : reçoit les trades, met à jour df_live, imprime en live
# ------------------------------------------------------------
PRINT_EVERY = 20          # affiche un résumé toutes les 20 transactions
EXPORT_EXCEL_EVERY = 200  # export xlsx toutes les 200 (optionnel)

@app.websocket("/trades")
async def trades(ws: WebSocket):
    global df_live

    await ws.accept()
    print("✅ C# connecté")

    try:
        while True:
            msg = await ws.receive_text()
            trade = json.loads(msg)

            # Sécurise: si une clé manque, on la crée à None
            row = {col: trade.get(col, None) for col in COLUMNS}

            # Ajout 1 ligne
            df_live.loc[len(df_live)] = row

            n = len(df_live)

            # --- petit dashboard live ---
            if n % PRINT_EVERY == 0:
                stats, df_enriched = compute_stats(df_live)

                pnl_total = df_enriched["PnL"].sum()
                pnl_by_asset = df_enriched.groupby("Actif")["PnL"].sum().sort_values(ascending=False)

                print("\n================ LIVE =================")
                print(f"Trades reçus : {n}")
                print(f"PnL total    : {pnl_total:.2f}")
                print("PnL par actif:")
                for k, v in pnl_by_asset.items():
                    print(f"  {k}: {v:.2f}")
                print("======================================\n")

                # Exemple : top 5 clients par PnL
                if not stats.empty:
                    top5 = stats.sort_values("sum", ascending=False).head(5)[["sum", "winrate (%)", "profit_factor", "expectancy"]]
                    print("TOP 5 clients (PnL / winrate / PF / exp):")
                    print(top5)
                    print()

            # --- export Excel périodique (optionnel) ---
            if n % EXPORT_EXCEL_EVERY == 0:
                stats, _ = compute_stats(df_live)
                if not stats.empty:
                    stats.to_excel("stats_clients.xlsx", index=True)
                    print("✅ Export Excel: stats_clients.xlsx")

    except WebSocketDisconnect:
        print("❌ C# déconnecté")
        
@app.get("/analyse/{client_id}", response_class=PlainTextResponse)
def analyse(client_id: int):
    global df_live

    if df_live.empty:
        return "Aucun trade reçu pour l'instant."

    stats, df_enriched = compute_stats(df_live)

    cid = str(client_id)
    if cid not in stats.index:
        return f"Client {client_id} introuvable (pas encore de trades)."


    # donc on capture le print dans un texte.
    import io
    import sys

    buffer = io.StringIO()
    old_stdout = sys.stdout
    sys.stdout = buffer
    try:
        analyser_client(stats, df_enriched, cid)
    finally:
        sys.stdout = old_stdout

    return buffer.getvalue()
