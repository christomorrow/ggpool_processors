### FARMER STARTUP
```
. ./activate
cd chia-blockchain-gui
export CHIA_ROOT=~/.chia/testnet7
chia configure -t true
npm run electron &
```

### FARMER CLI
```
chia start farmer
chia farm summary
chia plots add -d /mnt/hgfs/plots

# Start GUI with testnet
cd /lib/chia-blockchain
export CHIA_ROOT=~/.chia/testnet7
./chia-blockchain
```

### NODE LIGHTSAIL STARTUP
```
cd /home/ubuntu/chia_pool/chia-blockchain
. ./activate
export CHIA_ROOT=~/.chia/testnet7
chia configure -t true

chia start wallet  # Will start full node as well.

chia show -s
chia wallet show  # May take few minutes)
chia start node
chia start wallet
```

```
cd ~/chia_pool/pool-reference
python3 -m venv ./venv && source ./venv/bin/activate
```

### POOL SERVER LIGHTSAIL STARTUP
```
cd ~/chia_pool/pool-reference && sudo CHIA_ROOT="/home/ubuntu/.chia/testnet7" ./venv/bin/python -m pool.pool_server
```

### PAYMENT PROCESSOR LIGHTSAIL STARTUP
```
cd ~/chia_pool/pool-reference && sudo CHIA_ROOT="/home/ubuntu/.chia/testnet7" ./venv/bin/python -m pool.payment_processor
```

### REWARD PROCESSOR LIGHTSAIL STARTUP
```
cd ~/chia_pool/pool-reference &&  sudo CHIA_ROOT="/home/ubuntu/.chia/testnet7" ./venv/bin/python -m pool.reward_processor
```

### PARTIAL PROCESSOR LIGHTSAIL STARTUP
```
cd ~/chia_pool/pool-reference &&  sudo CHIA_ROOT="/home/ubuntu/.chia/testnet7" ./venv/bin/python -m pool.partial_processor
```

### SETUP DATABASE
```
python3 -m venv ./venv && source ./venv/bin/activate
./venv/bin/python -m pool.store.mysql_store_stress_test MysqlStoreStressTest.test_execute_in
./venv/bin/python -m pool.store.mysql_store_create create_table --clear_tables
./venv/bin/python -m pool.store.mysql_store_stress_test MysqlStoreStressTest.test_insert_testdata
```

### STOP
```
pgrep -af python
sudo kill -s TERM 18055
```

### Plotting Windows
```
chia_plot.exe -r 8 -t E:\temp\ -d D:\plots\1448729018\ -f a03e87cacc7780de0744a1d6bedce185622661b02784b3bbecc20f22ccd6f7b8eb754cf5df25b10eca7ef3416d9e5483 -c txch1sstgmkhzg8d9dmam3k6fxdpcgztvy0ggecj5pjlqd5350p8k4musgl5g97

chia_plot.exe -r 8 -t E:\temp\ -d D:\plots\2733477866\ -f 929f363d8a2f7d068153bb729539b247e3f3489546e6f107b30948722eacf309f38153799d015b90d547aeca3a9ae5d8 -c txch1g6m4ldugeptws6ezwfgrmsttglscyy5sc9n8zy0qahkq86k7t0qq30aq3g
```

pool contract: txch1sstgmkhzg8d9dmam3k6fxdpcgztvy0ggecj5pjlqd5350p8k4musgl5g97
payee address: 20708ff7c8b109080e0de56621361f2a3766ee5d2247e57fbbc1778cf4dc7173

testnet-node.chia.net:58444

### Pool Testnet payout wallet.
```
Fingerprint: 3844841818
Master public key (m): 9262919f8a1d109ee45a3e64efcba508b07c6759d281fb2d0b7e9e97a07565268f1f94d64a885e34f3abbe1374311363
Farmer public key (m/12381/8444/0/0): b5e1348196efdbc077f1586e103578bba8221dbf149adc9680d1576029c73057f1a3410b68ede6629f029be5f23ecb34
Pool public key (m/12381/8444/1/0): b8490b81b99ee4c301d9d9028d78b9f46ad95c8237263d754849ebd382b49ffb7f6acb90d0a6376ee97e2982034884c1
First wallet address: txch1lxqk0sfc9yeud9r8nykk28qlwq4sehesnk5ztnh954z6p0q0ak4scexgfn
Master private key (m): 37dc82aaf4ca1e322a375f949712bd2931ba1f346cc50ffa70a575436c615e21
First wallet secret key (m/12381/8444/2/0): <PrivateKey 305db2636857ad2d9b1363532e0ab8bc16970b50a1bd84d5f32bc6c492f08e04>
  Mnemonic seed (24 secret words):
current woman equal glue push chalk include uphold grain owner second response cheese summer skirt speed discover dismiss piano slender wall dolphin asthma rail
```

### Pool Testnet fee collection wallet.
```
Fingerprint: 3726800886
Master public key (m): b951041007ed8183cf70d1b33308ed300d8cdc887950aec75317e22f77b915e2fb3d070db3aebe0e8f90ee3930292abd
Farmer public key (m/12381/8444/0/0): 911631036faa5dcf20a8b1b2cf1d6021f299b73eba56da0b4796c3a97fe527fd12206be7faf291b2e5af6341d4129c43
Pool public key (m/12381/8444/1/0): b0dea640822fea0581a100bb326eec58d41b158ffac12189e8a3b9bfafcd5eaf52ac5925d50012e7d5e0154e885071d0
First wallet address: txch1l6zc5majnkj3xd9r5z58w89z02kvupwgl06alhtyn5prg2jhsf3qn2uhaz
Master private key (m): 49b1aaff477ea75cb62edaabe0465ec6310254fe03294a5e97d289aa674592fc
First wallet secret key (m/12381/8444/2/0): <PrivateKey 36e978f6fed33b5b4bf6df5822aeed9a977f5c8167a2e705f1873e6f5b3797a8>
  Mnemonic seed (24 secret words):
main west example indicate hip purse inch real aunt turn little search cook detect eight canal dirt demand ostrich credit help pigeon lounge hobby
```

### Farmer 1 Testnet wallet.
```
Fingerprint: 1448729018
Master public key (m): 931e987b15233dca645f507edb60348688891b5aa37e289e38c99f66ea236309cf7e0bda5c7e1102a763f86208a7f106
Farmer public key (m/12381/8444/0/0): a03e87cacc7780de0744a1d6bedce185622661b02784b3bbecc20f22ccd6f7b8eb754cf5df25b10eca7ef3416d9e5483
Pool public key (m/12381/8444/1/0): 93fd5b6779f1334deb35dacb85d8a74bb3ddda7998811f28618d17fc488c70155de7d9401fba2ffadc2c5302a19c506a
First wallet address: txch1lq24n8sh6w5wc8cwlgwca7xvfyvax6vrjvak4xkwa4grwm3uxjes73crhu
Master private key (m): 0d9c3df799c0064440df45cf209917391e9e191cd092180a433a05fef8947bb4
First wallet secret key (m/12381/8444/2/0): <PrivateKey 43422f849bd5d1cb52f6e440d43bc7e738544bdab7c195d1998e74dc89b9db40>
  Mnemonic seed (24 secret words):
cargo poem reject dolphin initial visit tell crazy marble club drum below flip project amateur ahead engage decorate fence dawn ramp certain tent twin
```

### Farmer 2 Testnet wallet.
```
Fingerprint: 2733477866
Master public key (m): 91bf2e0742a57600d1ec8e7ce1c3e2caf9f46caadc96035eba041fa3e7ab9d2c312637872f7a2a330ebb6af312ea72cf
Farmer public key (m/12381/8444/0/0): 929f363d8a2f7d068153bb729539b247e3f3489546e6f107b30948722eacf309f38153799d015b90d547aeca3a9ae5d8
Pool public key (m/12381/8444/1/0): b374aabf09714ee85ccc1368aff4cf4dcd7c4f5a7d1f78e10fee30ed3fb79fb5af0eb059953586100db48d03996722d4
First wallet address: txch1uszwdy458jwrvu2dy2e8v8dltkanw84m7jqaynx92r4ah30x98yqc7m8z5
Master private key (m): 70ea092087ea86ab16ea3f4e1afa92887e55338c4ded86e4d16df3f1d4065f9f
First wallet secret key (m/12381/8444/2/0): <PrivateKey 091ec31904f441dcacf7c114617e89275db0c93164aea7812bc4fc63b0849e77>
  Mnemonic seed (24 secret words):
adjust climb must coffee drop enough fantasy feature sketch lonely other poem scan rose trial brand cat surge muscle outer truck park lawsuit dinosaur
Pool contract: txch1g6m4ldugeptws6ezwfgrmsttglscyy5sc9n8zy0qahkq86k7t0qq30aq3g
```


Q: whoa did anyone experience a drop in their difficulty and share rates
A: Difficulty is adjusted automatically based on how many partials your pool has sent in over some time. If you happen to be unlucky and not find any for
 a while it may drop your difficulty to try and increase partials sent to the pool by your farm

### PLOTS NOT SHOWING VMWARE
```
sudo vmhgfs-fuse .host:/ /mnt/hgfs/ -o allow_other -o uid=1000

/mnt/hgfs/plots
```

### DATABASE
```
mysql -h <endpoint> -u <user> -p
aws lightsail get-relational-database-parameters --relational-database-name Database-1
```

### DATABASE BENCHMARKS
30k records, 5000 inserts per connection, 6 connections, 9.8s, 500 inserts/second per connection

30k records, 30k select per connection, 1 connections, 1.26s, 23,790 selects/second per connection

### ADD EXISTING WALLET TO MACHINE
```
chia wallet show
chia keys add
<ENTER 24 WORDS>
```

### CREATE WALLET
```
chia keys generate
chia keys show --show-mnemonic-seed
```

### DELETE WALLET
```
chia keys delete -f 316987200
```
