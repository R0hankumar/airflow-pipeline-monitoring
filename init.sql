
CREATE TABLE sales (
  order_id INT PRIMARY KEY,
  customer TEXT,
  product TEXT,
  quantity INT,
  amount NUMERIC(10,2),
  loaded_at TIMESTAMP DEFAULT now()
);

CREATE TABLE pipeline_log (
  id SERIAL PRIMARY KEY,
  run_id TEXT,
  dag_id TEXT,
  task_id TEXT,
  status TEXT,
  error_message TEXT,
  logged_at TIMESTAMP DEFAULT now()
);
