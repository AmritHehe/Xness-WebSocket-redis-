import {WebSocket} from 'ws';
import {Client} from 'pg'
import {createClient} from "redis"
const ws = new WebSocket("wss://stream.binance.com:9443/stream?streams=btcusdt@aggTrade");

const buffer :any[] = [];
const client = new Client({
  user: "postgres",
  host: "localhost",   
  database: "trades_db",
  password: "Amrit123@",
  port: 5432,          
});
const redis = createClient(); 
redis.on("error" , (err) => console.error("Redis Client error" , err)); 
await redis.connect(); 
console.log("connected to redis")
await client.connect()
console.log("connected to timesale db") ; 


let arr :any = []
ws.on('error', console.error);


ws.on('open', function open() {
  console.log("connected to binance server")
});

ws.on('message', async function message(data) {
  const msg = JSON.parse(data.toString());
  const trade = msg.data;
  buffer.push({
    ts : new Date(trade.T),
    price : parseFloat(trade.p),
  })
  const pubsub = msg;
  if(!trade || !trade.p) return ; 
  let buyprice  = (Number(trade.p)+20).toString()
  const payload = {
    ts: trade.T,                // trade time (ms)
    price: parseFloat(trade.p), // trade price
    buy : parseFloat(buyprice),
    qty: parseFloat(trade.q),   // trade quantity
    asset: trade.s              // symbol, e.g. BTCUSDT
  };
   await redis.publish("trades", JSON.stringify(payload));
  // console.log("📢 Published trade:", payload);

})
setInterval(async () => {
  if (buffer.length === 0) return;

  const values = buffer.map(t => `('${t.ts.toISOString()}', 'BTCUSDT', ${t.price})`).join(',');
  try {
    await client.query(`INSERT INTO trades_raw (time, asset, price) VALUES ${values}`);
    buffer.length = 0; // clear buffer
    console.log("pushed to the database")
  } catch (err) {
    console.error("DB batch insert error", err);
  }
}, 10000); 




//make a ws server talk to another server or just extract binance data here , collect it in queue or chunks of array , after 5 sec , push that array to database , and then clear the array , keep repeating the process , imp , must send only necessary part to data base , HIGH LOW OPEN CLOSE , also learn about timespace dataz




//why no express or be ? 
//three way handshake or why express agar set time out hi use krna h to 
