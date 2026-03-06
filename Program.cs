using System;
using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using CsvHelper;
using HtmlAgilityPack;
using TradingBot.Managers;
using TradingBot.Methods;
using TradingBot.Models;
using static TradingBot.Methods.TradeRunner;



// data provider : tache async infinite wait 5 sec + et recupérer dans la queue queue
// 3 methodes qui revc

/////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// WEBSOCKET//
////////////////////////////////////////////////////////////////////////////////////////////////////////////////
public class WsTradeStreamer
{
    private readonly string _wsUrl;

    public WsTradeStreamer(string wsUrl)
    {
        _wsUrl = wsUrl;
    }

    public async Task Run()
    {
        using var ws = new ClientWebSocket();
        await ws.ConnectAsync(new Uri(_wsUrl), CancellationToken.None);
        Console.WriteLine($"{DateTime.Now:HH:mm} : WS connected -> {_wsUrl}");

        //Tâche qui lit en continu 
        _ = Task.Run(async () =>
        {
            var buffer = new byte[4096];
            try
            {
                while (ws.State == WebSocketState.Open)
                {
                    var result = await ws.ReceiveAsync(new ArraySegment<byte>(buffer), CancellationToken.None);

                    if (result.MessageType == WebSocketMessageType.Close)
                    {
                        Console.WriteLine($"{DateTime.Now:HH:mm} : WS close received from server");
                        await ws.CloseAsync(WebSocketCloseStatus.NormalClosure, "ok", CancellationToken.None);
                        break;
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"{DateTime.Now:HH:mm} : WS receive error: {ex.Message}");
            }
        });

        while (true)
        {
            if (TradeBuffer.TradesForWs.TryDequeue(out Trade trade))
            {   
                string json = JsonSerializer.Serialize(trade);
                byte[] bytes = Encoding.UTF8.GetBytes(json);

                await ws.SendAsync(bytes, WebSocketMessageType.Text, endOfMessage: true, CancellationToken.None);
            }
            else
            {
                await Task.Delay(20);
            }
        }
    }
}

/////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// MAIN //
/////////////////////////////////////////////////////////////////////////////////////////////////////////////////

namespace TradingBot
{
        namespace TradingBot
    {
        class Program
        {
            static async Task Main(string[] args)
            {
                // SAISIE : NOMBRE DE CLIENTS
                int nbClients = 0;
                while (true)
                {
                    Console.Write("Number of clients to simulate : ");
                    string input = Console.ReadLine();

                    try
                    {
                        nbClients = int.Parse(input);

                        if (nbClients > 0)
                        {
                            break;
                        }
                    }
                    catch
                    {
                        Console.WriteLine("Error : Invalid Number");
                    }
                }

                // CREATION DES CLIENTS
                List<Client> clients = new List<Client>();
                for (int i = 0; i < nbClients; i++)
                {
                    clients.Add(ClientFactory.CreateClient());
                }
                Console.WriteLine($"{nbClients} clients were generated");

                // SAUVEGARDE DU CSV : Clients_Sheet            
                using (var writer = new StreamWriter("Clients_Sheet.csv"))
                {
                    writer.WriteLine("ClientId;Capital;Equity;Profil;Timeframe;Volume;R3;Actifs");

                    foreach (var client in clients)
                    {
                        string actifs = string.Join(".", client.Actifs);
                        writer.WriteLine($"{client.ClientId};{client.Capital};{client.Equity};{client.Profil};{client.Timeframe};{client.Volume};{client.R3};{actifs}");
                    }
                }
                Console.WriteLine($"File initialized : Clients_Sheet.csv");

                // INITIALISATION DU CSV : Trades_Sheet
                using (var writer = new StreamWriter("Trades_Sheet.csv"))
                    writer.WriteLine("Client Id;Trade Id;Actif;Sens;Volume;Horo;Entry;Horo;Exit;SL;TP;Modif SL;Duration;Comment;PnL;Spread");
                Console.WriteLine($"File initialized : Trades_Sheet.csv");

                // LANCEMENT DES THREADS

                // Liste des tasks parallèles
                List<Task> tasks = new List<Task>();

                // Threads : MarketData
                // Spots & Spreads
                string[] actifs_list = { "EURUSD", "EURGBP", "GBPUSD" };
                foreach (var actif in actifs_list)
                {
                    tasks.Add(Task.Run(async () =>
                    {
                        while (true)
                        {
                            await MarketData.SpotSpreadProvider(actif);
                            await Task.Delay(5000);
                        }
                    }));
                }
                // Vol
                tasks.Add(Task.Run(async () =>
                {
                    while (true)
                    {
                        await MarketData.VolProvider();
                        await Task.Delay(5000);
                    }
                }));

                // CHECK : Market Data
                while (true)
                {
                    bool datacheck =
                        MarketData.spot_eurusd != 0 && MarketData.spot_eurgbp != 0 && MarketData.spot_gbpusd != 0 &&
                        MarketData.spread_eurusd != 0 && MarketData.spread_eurgbp != 0 && MarketData.spread_gbpusd != 0 &&
                        MarketData.vol_eurusd_hf != 0 && MarketData.vol_eurgbp_hf != 0 && MarketData.vol_usdgbp_hf != 0 &&
                        MarketData.vol_eurusd_day != 0 && MarketData.vol_eurgbp_day != 0 && MarketData.vol_usdgbp_day != 0 &&
                        MarketData.vol_eurusd_swing != 0 && MarketData.vol_eurgbp_swing != 0 && MarketData.vol_usdgbp_swing != 0;

                    if (datacheck)
                    {
                        Console.WriteLine($"{DateTime.Now:HH:mm} : Market Data Initialized");
                        break;
                    }

                    else
                    {
                        Console.WriteLine($"{DateTime.Now:HH:mm} : Awaiting Market Data");
                        await Task.Delay(500);
                    }
                }

                // Threads : trade client × actif
                foreach (var client in clients)
                {
                    foreach (var actif in client.Actifs)
                    {
                        tasks.Add(Task.Run(async () =>
                        {
                            while (true)
                            {
                                try
                                {
                                    await TradeRunner.RunTrade(client, actif);
                                }
                                catch (Exception)
                                {
                                    Console.WriteLine($"{DateTime.Now:HH:mm} : Failure (TradeRunner)");
                                }
                            }
                        }));
                    }
                }

                // Thread : écriture csv
                CsvManager csv = new CsvManager();
                csv.Clients = clients;
                tasks.Add(Task.Run(async () =>
                {
                    try
                    {
                        await csv.SaveCsv();
                    }
                    catch (Exception)
                    {
                        Console.WriteLine($"{DateTime.Now:HH:mm} : Failure (SaveCSV)");
                    }
                }));

                // ✅ AJOUT WEBSOCKET (placé AVANT WhenAll)
                WsTradeStreamer wsStreamer = new WsTradeStreamer("ws://127.0.0.1:8000/trades");
                tasks.Add(Task.Run(async () =>
                {
                    try
                    {
                        await wsStreamer.Run();
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine($"{DateTime.Now:HH:mm} : Failure (WsTradeStreamer) : {ex.Message}");
                    }
                }));

                // On attend toutes les tâches (boucles infinies : ne termine jamais)
                Console.WriteLine($"{DateTime.Now:HH:mm} : All Threads Launched");
                await Task.WhenAll(tasks);
            }
        }

}
}
    /////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // MODELS //
    /////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    namespace TradingBot.Models
{
    public class Client
    {
        public int ClientId { get; set; }
        public double Capital { get; set; }
        public double Equity { get; set; }
        public string Profil { get; set; }
        public string Timeframe { get; set; }
        public string Volume { get; set; }
        public double R3 { get; set; }
        public List<string> Actifs { get; set; }

    }

    public class Trade
    {
        // ENTRY
        public int ClientId { get; set; }
        public int TradeId { get; set; }
        public string Actif { get; set; }
        public string Sens { get; set; }
        public double Volume { get; set; }
        public double EntryPrice { get; set; }
        public double Spread { get; set; }
        public double? SL { get; set; }
        public double? TP { get; set; }
        public int? ModifSL { get; set; }
        public DateTime EntryHoro { get; set; }

        // EXIT
        public double ExitPrice { get; set; }
        public string? ExitCom { get; set; }
        public double PnL { get; set; }
        public DateTime ExitHoro { get; set; }
        public TimeSpan Duration { get; set; }
    }
}

/////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// METHODES //
/////////////////////////////////////////////////////////////////////////////////////////////////////////////////

namespace TradingBot.Methods
{
    public class ClientFactory
    {
        private static int last_client_id = 0;
        private static Random rnd = new Random();

        public static Client CreateClient()
        {
            // ID CLIENT
            last_client_id++;
            int client_id = last_client_id;

            // CAPITAL
            double capital = rnd.NextDouble() * (10000 - 200) + 200;
            capital = Math.Round(capital, 2);

            // PROFIL
            string[] profil_ = { "NOVICE", "AMATEUR", "EXPERT" };
            string profil = profil_[rnd.Next(profil_.Length)];

            // TIMEFRAME
            string[] timeframe_ = { "HF", "DAY", "SWING" };
            string timeframe = timeframe_[rnd.Next(timeframe_.Length)];

            // VOLUME
            string[] volume_ = { "FIXE", "VARIABLE" };
            string volume = volume_[rnd.Next(volume_.Length)];

            double r3 = rnd.NextDouble() * (3 - 1) + 1;
            r3 = Math.Round(r3, 1);

            // ACTIFS
            var actifs = new List<string> { "EURUSD", "EURGBP", "GBPUSD" };
            int nbActifs = rnd.Next(1, actifs.Count + 1);
            actifs = actifs
                .OrderBy(x => rnd.Next())
                .Take(nbActifs)
                .ToList();

            return new Client
            {
                ClientId = client_id,
                Capital = capital,
                Equity = capital,
                Profil = profil,
                Timeframe = timeframe,
                Volume = volume,
                R3 = r3,
                Actifs = actifs
            };
        }
    }

    public class MarketData
    {
        private static readonly HttpClient request = new HttpClient();
        static MarketData()
        {
            request.DefaultRequestHeaders.Add("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)");
            request.DefaultRequestHeaders.Add("DNT", "1");
        }

        public static async Task VolProvider()
        {
            string url = $"https://www.myfxbook.com/forex-market/volatility?rand={new Random().NextDouble()}";

            while (true)
            {
                try
                {
                    var response = request.GetStringAsync(url).Result;

                    var html = new HtmlDocument();
                    html.LoadHtml(response);

                    vol_eurusd_hf = double.Parse(html.DocumentNode.SelectSingleNode("//*[@id='EURUSDTimeScale5']").InnerText.Trim(), CultureInfo.InvariantCulture);
                    vol_eurusd_day = double.Parse(html.DocumentNode.SelectSingleNode("//*[@id='EURUSDTimeScale1440']").InnerText.Trim(), CultureInfo.InvariantCulture);
                    vol_eurusd_swing = double.Parse(html.DocumentNode.SelectSingleNode("//*[@id='EURUSDTimeScale43200']").InnerText.Trim(), CultureInfo.InvariantCulture);

                    vol_eurgbp_hf = double.Parse(html.DocumentNode.SelectSingleNode("//*[@id='EURGBPTimeScale5']").InnerText.Trim(), CultureInfo.InvariantCulture);
                    vol_eurgbp_day = double.Parse(html.DocumentNode.SelectSingleNode("//*[@id='EURGBPTimeScale1440']").InnerText.Trim(), CultureInfo.InvariantCulture);
                    vol_eurgbp_swing = double.Parse(html.DocumentNode.SelectSingleNode("//*[@id='EURGBPTimeScale43200']").InnerText.Trim(), CultureInfo.InvariantCulture);

                    vol_usdgbp_hf = double.Parse(html.DocumentNode.SelectSingleNode("//*[@id='GBPUSDTimeScale5']").InnerText.Trim(), CultureInfo.InvariantCulture);
                    vol_usdgbp_day = double.Parse(html.DocumentNode.SelectSingleNode("//*[@id='GBPUSDTimeScale1440']").InnerText.Trim(), CultureInfo.InvariantCulture);
                    vol_usdgbp_swing = double.Parse(html.DocumentNode.SelectSingleNode("//*[@id='GBPUSDTimeScale43200']").InnerText.Trim(), CultureInfo.InvariantCulture);

                    break;
                }
                catch
                {
                    Console.WriteLine($"{DateTime.Now:HH:mm} : Failure (VolProvider)");
                }
            }
        }

        public static double vol_eurusd_hf;
        public static double vol_eurusd_day;
        public static double vol_eurusd_swing;
        public static double vol_eurgbp_hf;
        public static double vol_eurgbp_day;
        public static double vol_eurgbp_swing;
        public static double vol_usdgbp_hf;
        public static double vol_usdgbp_day;
        public static double vol_usdgbp_swing;

        public static double Vol(string actif, string timeframe)
        {
            return (actif, timeframe) switch
            {
                ("EURUSD", "HF") => vol_eurusd_hf,
                ("EURUSD", "DAY") => vol_eurusd_day,
                ("EURUSD", "SWING") => vol_eurusd_swing,
                ("EURGBP", "HF") => vol_eurgbp_hf,
                ("EURGBP", "DAY") => vol_eurgbp_day,
                ("EURGBP", "SWING") => vol_eurgbp_swing,
                ("GBPUSD", "HF") => vol_usdgbp_hf,
                ("GBPUSD", "DAY") => vol_usdgbp_day,
                ("GBPUSD", "SWING") => vol_usdgbp_swing,
            };
        }

        public static async Task SpotSpreadProvider(string actif)
        {
            string url = actif switch
            {
                "EURUSD" => $"https://www.ig.com/en/forex/marches-forex/eur-usd?rand={new Random().NextDouble()}",
                "EURGBP" => $"https://www.ig.com/en/forex/marches-forex/eur-gbp?rand={new Random().NextDouble()}",
                "GBPUSD" => $"https://www.ig.com/en/forex/marches-forex/gbp-usd?rand={new Random().NextDouble()}",
            };

            while (true)
            {
                try
                {
                    var response = await request.GetStringAsync(url);

                    var html = new HtmlDocument();
                    html.LoadHtml(response);

                    var bid_ = html.DocumentNode.SelectSingleNode("//*[@data-field='BID']");
                    var ask_ = html.DocumentNode.SelectSingleNode("//*[@data-field='OFR']");

                    double bid = double.Parse(bid_.InnerText.Trim(), CultureInfo.InvariantCulture);
                    double ask = double.Parse(ask_.InnerText.Trim(), CultureInfo.InvariantCulture);

                    double mid = (bid + ask) / 2;
                    double spot = Math.Round(mid, 5);

                    double spread = (ask - bid) * Math.Pow(10, 4);
                    spread = Math.Round(spread, 1);

                    if (actif == "EURUSD")
                    {
                        spot_eurusd = spot;
                        spread_eurusd = spread;
                    }
                    else if (actif == "EURGBP")
                    {
                        spot_eurgbp = spot;
                        spread_eurgbp = spread;
                    }
                    else if (actif == "GBPUSD")
                    {
                        spot_gbpusd = spot;
                        spread_gbpusd = spread;
                    }

                    break;
                }
                catch
                {
                    Console.WriteLine($"{DateTime.Now:HH:mm} : Failure (SpotSpreadProvider{actif})");
                }
            }
        }

        public static double spot_eurusd;
        public static double spread_eurusd;
        public static double spot_eurgbp;
        public static double spread_eurgbp;
        public static double spot_gbpusd;
        public static double spread_gbpusd;

        public static double Spot(string actif)
        {
            return actif switch
            {
                "EURUSD" => spot_eurusd,
                "EURGBP" => spot_eurgbp,
                "GBPUSD" => spot_gbpusd,
            };
        }

        public static double Spread(string actif)
        {
            return actif switch
            {
                "EURUSD" => spread_eurusd,
                "EURGBP" => spread_eurgbp,
                "GBPUSD" => spread_gbpusd,
            };
        }
    }

    public class MarketLive
    {
        public static async Task<double> PnlLive(string actif, string sens, double nb_lots, double p1, double p2)
        {
            // Résultat en pips
            double pips = 0;
            if (sens == "LONG")
            {
                pips = Math.Round((-p1 + p2) * Math.Pow(10, 4));
            }
            else if (sens == "SHORT")
            {
                pips = Math.Round((p1 - p2) * Math.Pow(10, 4));
            }

            // Conversion en 2ème devise
            double pnl = pips * 10 * nb_lots;

            // Conversion en Euro
            if (actif == "GBPUSD" || actif == "EURUSD")
            {
                pnl = pnl / MarketData.Spot("EURUSD");
            }
            else if (actif == "EURGBP")
            {
                pnl = pnl / MarketData.Spot("EURGBP");
            }

            pnl = Math.Round(pnl, 2);

            return pnl;
        }
    }

    public class TradeRunner
    {
        public static int leverage = 100;
        private static int last_trade_id = 0;
        private static Random rnd = new Random();

        public static async Task<Trade> RunTrade(Client client, string actif)
        {
            int client_id = client.ClientId;
            double equity = client.Equity;
            string profil = client.Profil;
            string timeframe = client.Timeframe;
            string volume = client.Volume;
            double r3 = client.R3;

            // Attendre une durée aléatoire
            if (timeframe == "HF")
                await Task.Delay(rnd.Next(0, 60_000));
            else if (timeframe == "DAY")
                await Task.Delay(rnd.Next(0, 300_000));
            else if (timeframe == "SWING")
                await Task.Delay(rnd.Next(0, 86_400_000));

            // ID TRADE
            last_trade_id++;
            int trade_id = last_trade_id;

            // Récupération des data
            double vol = MarketData.Vol(actif, timeframe) / Math.Pow(10, 4);
            double entry_price = MarketData.Spot(actif);
            double spread = MarketData.Spread(actif);
            DateTime entry_horo = DateTime.Now;

            // Génère les paramètres
            // Sens
            string[] sens_ = { "LONG", "SHORT" };
            string sens = sens_[rnd.Next(sens_.Length)];

            // Volume
            double volume_ = 0;
            if (volume == "FIXE")
            {
                if (profil == "NOVICE")
                    volume_ = 0.7 * equity;
                if (profil == "AMATEUR")
                    volume_ = 0.2 * equity;
                if (profil == "EXPERT")
                    volume_ = 0.1 * equity;
            }
            if (volume == "VARIABLE")
            {
                if (profil == "NOVICE")
                    volume_ = (rnd.NextDouble() * (0.9 - 0.5) + 0.5) * equity;
                if (profil == "AMATEUR")
                    volume_ = (rnd.NextDouble() * (0.3 - 0.1) + 0.1) * equity;
                if (profil == "EXPERT")
                    volume_ = (rnd.NextDouble() * (0.15 - 0.05) + 0.05) * equity;
            }
            volume_ = Math.Round(volume_, 2);

            double nb_lots = volume_ * leverage / 100000;
            nb_lots = Math.Round(nb_lots, 2);
            if (nb_lots * 100000 / leverage > equity)
                nb_lots = nb_lots - 0.01;
            if (nb_lots <= 0)
                return null;

            // SL & TP
            double P_sltp = 0;
            double P_modif = 0;
            if (profil == "NOVICE")
            {
                P_sltp = 0.2;
                P_modif = 0.7;
            }
            if (profil == "AMATEUR")
            {
                P_sltp = 0.7;
                P_modif = 0.5;
            }
            if (profil == "EXPERT")
            {
                P_sltp = 0.1;
                P_modif = 0.05;
            }

            double? sl = null;
            double? tp = null;
            int? modif_sl = null;
            if (rnd.NextDouble() <= P_sltp)
            {
                sl = vol / r3;
                tp = vol;

                modif_sl = 0;
                while (true)
                {
                    if (rnd.NextDouble() <= P_modif)
                    {
                        sl += (rnd.NextDouble() * (0.8 - 0.1) + 0.1) * vol;
                        modif_sl++;
                    }
                    else
                        break;
                }

                if (sens == "LONG")
                {
                    sl = entry_price - sl;
                    sl = Math.Round(sl.Value, 5);
                    tp = entry_price + tp;
                    tp = Math.Round(tp.Value, 5);
                }
                else if (sens == "SHORT")
                {
                    sl = entry_price + sl;
                    sl = Math.Round(sl.Value, 5);
                    tp = entry_price - tp;
                    tp = Math.Round(tp.Value, 5);
                }
            }

            // Durée
            TimeSpan duration_max = TimeSpan.Zero;
            if (sl == null && tp == null)
            {
                if (timeframe == "HF")
                    duration_max = TimeSpan.FromMinutes(rnd.NextDouble() * (5 - 1) + 1); // 1 à 5 minutes
                else if (timeframe == "DAY")
                    duration_max = TimeSpan.FromMinutes(rnd.NextDouble() * (1440 - 5) + 5); // 5 à 1440 minutes
                else if (timeframe == "SWING")
                    duration_max = TimeSpan.FromMinutes(rnd.NextDouble() * (7200 - 1440) + 1440); // 1440 à 7200 minutes
            }
            else
            {
                if (timeframe == "HF")
                    duration_max = TimeSpan.FromMinutes(5);
                else if (timeframe == "DAY")
                    duration_max = TimeSpan.FromMinutes(1440);
                else if (timeframe == "SWING")
                    duration_max = TimeSpan.FromMinutes(7200);
            }

            // Lancement et Check conditions de sortie
            string exit_com = "";
            TimeSpan duration = TimeSpan.Zero;
            DateTime exit_horo = entry_horo;
            double exit_price = entry_price;
            double pnl = 0;
            double last_pnl = 0;
            while (true)
            {
                await Task.Delay(1000);

                exit_price = MarketData.Spot(actif);
                pnl = await MarketLive.PnlLive(actif, sens, nb_lots, entry_price, exit_price);
                exit_horo = DateTime.Now;

                // MAJ : Equity
                double equity_var = pnl - last_pnl;
                client.Equity += equity_var;
                last_pnl = pnl;

                // Check : SL ou TP
                if (sl.HasValue && tp.HasValue)
                {
                    if ((sens == "LONG" && exit_price <= sl) || (sens == "SHORT" && exit_price >= sl))
                    {
                        exit_com = "SL reached";
                        break;
                    }
                    else if ((sens == "LONG" && exit_price >= tp) || (sens == "SHORT" && exit_price <= tp))
                    {
                        exit_com = "TP reached";
                        break;
                    }
                }
                // Check : Durée
                duration = DateTime.Now - entry_horo;
                if (duration >= duration_max)
                {
                    exit_com = "Duration reached";
                    break;
                }
                // Check : Niveau de marge
                double used_margin = 100000 * nb_lots / leverage;
                double margin_rate = client.Equity / used_margin;
                if (margin_rate < 0.1)
                {
                    exit_com = "Margin level < 10%";
                    break;
                }
            }

            // Fin du Trade, ajout dans la queue
            Trade trade = new Trade
            {
                ClientId = client_id,
                TradeId = trade_id,
                Actif = actif,
                Sens = sens,
                Volume = nb_lots,
                EntryPrice = entry_price,
                Spread = spread,
                SL = sl,
                TP = tp,
                ModifSL = modif_sl,
                EntryHoro = entry_horo,
                ExitPrice = exit_price,
                ExitCom = exit_com,
                PnL = pnl,
                ExitHoro = exit_horo,
                Duration = duration
            };
            TradeBuffer.TradesForCsv.Enqueue(trade);
            TradeBuffer.TradesForWs.Enqueue(trade);


            // Fin du Trade, Return
            return null;
        }
    }

    public static class TradeBuffer
    {
        public static ConcurrentQueue<Trade> TradesForCsv = new ConcurrentQueue<Trade>();
        public static ConcurrentQueue<Trade> TradesForWs = new ConcurrentQueue<Trade>();
    }
}

/////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Managers //
/////////////////////////////////////////////////////////////////////////////////////////////////////////////////

namespace TradingBot.Managers
{
    public class CsvManager
    {
        public List<Client> Clients { get; set; }

        public async Task SaveCsv()
        {
            while (true)
            {
                await Task.Delay(60000); // toutes les 60 secondes

                // Trade csv
                int count = 0;
                using (var writer = new StreamWriter("Trades_Sheet.csv", true))
                {
                    while (TradeBuffer.TradesForCsv.TryDequeue(out Trade trade))
                    {
                        writer.WriteLine
                            (
                                $"{trade.ClientId};" +
                                $"{trade.TradeId};" +
                                $"{trade.Actif};" +
                                $"{trade.Sens};" +
                                $"{trade.Volume};" +
                                $"{trade.EntryHoro:yyyy-MM-dd HH:mm:ss};" +
                                $"{trade.EntryPrice};" +
                                $"{trade.ExitHoro:yyyy-MM-dd HH:mm:ss};" +
                                $"{trade.ExitPrice};" +
                                $"{trade.SL};" +
                                $"{trade.TP};" +
                                $"{trade.ModifSL};" +
                                $"{Math.Round(trade.Duration.TotalMinutes, 2)};" +
                                $"{trade.ExitCom};" +
                                $"{trade.PnL};" +
                                $"{trade.Spread}"
                                );
                        count++;
                    }
                }
                Console.WriteLine($"{DateTime.Now:HH:mm} : {count} Trades Recorded");

                // Clients csv
                using (var writer = new StreamWriter("Clients_Sheet.csv"))
                {
                    writer.WriteLine("ClientId;Capital;Equity;Profil;Timeframe;Volume;R3;Actifs");

                    foreach (var client in Clients)
                    {
                        string actifs = string.Join(".", client.Actifs);
                        writer.WriteLine($"{client.ClientId};{client.Capital};{client.Equity};{client.Profil};{client.Timeframe};{client.Volume};{client.R3};{actifs}");
                    }
                }
                Console.WriteLine($"{DateTime.Now:HH:mm} : Clients Equities Updated");
            }
        }
    }
}