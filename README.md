# How to set up and run project

1. Create virtual environment (you know how)
```bash
python3 -m venv .venv
source .venv/bin/activate
```

2. Install requirements (you know how)
```bash
pip3 install -r requirements.txt
```

3. Run the server
```bash
python3 main.py
```

# Running test utility

1. Ensure the server is DOWN. The test utility will try to start the server anew on 0.0.0.0:8000

2. Run the command
```bash
python test_system.py test --scenario all --experiment-repeats 10 --calls-per-url 10 --output experiments --max-concurrent 10 --timeout-sec 4
```

Short explanation of arguments:
- experiment-repeats: how many times each scenario & strategy combination is run. Useful for averaging out the stochasticity.
- calls-per-url: how many times one url is called within one experiment. Used for meaningful strategy adaptation.
- output: dir to store the metrics.csv with experiment data. Ensure the directory exists.
- max-concurrent: strategy setting (see task).
- timeout-sec: strategy setting (see task).
