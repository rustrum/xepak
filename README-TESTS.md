# Xepak performance

There are no plans to build an uber tests suite or compare Xepak with native Rust+DB app performance or other apps.
Xepak is not a DB engine. Possible overhead is all what matters not a network/DB/SQL query/Storage performance.
Latency, percentiles and other stuff is out of scope here considering fast rps rate.

Current tests are simple generic estimation of how Xepak performs as an intermediate layer.
You can launch this tests on your hardware to get reasonable metrics for your particular setup.

If current tests numers look decent to you then Xepak could fit your needs.

Tests could be found in the [simple API configuraion](./examples/simple-api/).

I used `oha` tool with 100/200 concurrent connections.
Number of requests per each test varied to run `oha` for 10 seconds at least.

|Test name|Description|
|---|---|
|**Insert raw**|Insert data using raw SQL query.|
|**Insert Lua**|Inserting data by building SQL in LUA script.|
|**Get raw**|Retreive record by Id via raw SQL query.|
|**Get Lua**|Retreive record by Id via SQL built by Lua.|
|**Lua roundtrip**|Lua script re-build K-V response from request arguments, DB is not affected.|

## SQLite tests results

Despite testing approach is not sophisticated enouph it was able to produce some meaningfull output.
And I have to say that these nubers are not so bad.
It all shows that Xepak DSL/Lua overhead is small.

Tests were executed on different hardware
in order to provide reasonable data set. 

|Device|Info|CPU|Storage|
|---|---|---|---|
|**W14S**|Win 11, Thinkpad T14s|Intel Core i5 1135G7|Toshiba KXG6AZNV256G|
|**ZG15v0**|Linux, Zephyrus G15|AMD Ryzen 7 6800HS, 1vCPU|WD PC SN735|
|**ZG15v1**|Linux, Zephyrus G15|AMD Ryzen 7 6800HS, 1 core (2vCPU)|WD PC SN735|
|**ZG15**|Linux, Zephyrus G15|AMD Ryzen 7 6800HS|WD PC SN735|
|**ZG15L**|Linux, Zephyrus G15, localhost|AMD Ryzen 7 6800HS|WD PC SN735|
|**ZG15LHDD**|Linux, Zephyrus G15, localhost|AMD Ryzen 7 6800HS|CMR HDD, 7200rpm, exFat|
|**ZG15LSD**|Linux, Zephyrus G15, localhost|AMD Ryzen 7 6800HS|microSD from Raspberry Pi|
|**RPB3**|Raspberry Pi 3 Model B|ARM Cortex-A53 @1.2GHz|microSD U3 XC1 A1 V30|
|**H11**|Hetzner CX11|1vCPU Intel Xeon Skylake|?|
|**M4P**|MacBook|M4Pro|Apple knows|
|**LY16**|Lenovo laptop, localhost|Intel Core Ultra 9 185H|SK hynix HFS001TEJ9X115N|
|**ZOMB**|Undead laptop from 2008|Intel Core2Duo T7700 @ 2.4GHz|ADATA SU630|


## Results

|Device|Insert raw<br />req/sec|Insert Lua<br />req/sec|Get raw<br />req/sec|Get Lua<br />req/sec|Lua rountrip<br />req/sec|
|---|---|---|---|---|---|
|**W14S**|4600/6600|4500/5600|15800/16000|13900/14700|46000|
|**RPB3**|1450|1230|860 (stable)|810 (stable)|6050|
|**H11**|4750|3550/3670|2880/3110|2640/2700|5200/5500|
|**ZOMB**|6360|4450/4590|4400|3910|20500/21120|
|**M4P**|15700/16100|16200/16600|33300|33800|36820|
|**ZG15v0**|13150|10200/10400|9850|8400|49300|
|**ZG15v1**|12900/13150|11100/11360|13000|11700/11850|49300|
|**ZG15**|16900/17300|13900/15300|40450|40440|49300|
|**ZG15L**|19000|15400|57600|46200|248600|
|**ZG15LHDD**|20700|14500/16070|67200/70900|59100/59690|248000|
|**ZG15LSD**|4420/13500/17400|15000/17600|52900|46200|252800|
|**LY16**|21400/22454|18300/19100|67800/68900|58900/59300|327000|

Let's look closely at the most weird observations.

**Localhost performance**

Localhost calls on linux are going via "shortcuts" and not passing through full network stack.
Which in some scenarios gives significant performance boost.

So you can have a public UI app that speaks with Xepak via localhost only and do not bother about HTTP calls overhead.

**Inserts are faster than selects**

Such tendency visible on slow CPUs or a single core/thread runners.
For some reasons writing SQLite data with WAL requre less CPU than retreiving it and decoding.
With more CPU power retreiving data becoming faster than inserting.

**Hundred of thousands req/sec on localhost!**

Yes it is possible for simple scenario that does not toch DB engine: `Input -> internal value -> Lua VM -> Internal value -> Output`.
This is where Lua optimization come into play.
These results tells us how small Lua VM overhead is.

**HDD is faster than SSD**

This finding was a very surprising for me.
I think that reason behind this is that HDD has 128Mb cache while test DB for this setup was much smaller.
Considering that there was no other task consuming HDD it's cache was utilized only for tests.

**(O_o) microSD what?**

Yea, it looks like SD card from Raspberry Pi is performing as good as SSD on a fast CPU.
Looks like OS level cache works good here.
BTW write tests not providing stable results - SD card could stuck a little during inserts.
Moreover selects are not so random. I query from the first thousands records.
But anyway we are not testing DB capabilities here but Xepak overhead.

