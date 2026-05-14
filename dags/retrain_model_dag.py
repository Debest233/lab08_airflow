import datetime
import os
import shutil
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score
import joblib
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator

# Ścieżki
DATA_DIR = '/opt/airflow/dags/data'
MODELS_DIR = '/opt/airflow/dags/models'
PROD_MODELS_DIR = '/opt/airflow/dags/models/production'

os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(MODELS_DIR, exist_ok=True)
os.makedirs(PROD_MODELS_DIR, exist_ok=True)


def generate_dummy_data():
    """Generuje przykładowe dane CSV."""
    from sklearn.datasets import make_classification
    X, y = make_classification(n_samples=200, n_features=4, random_state=42)
    df = pd.DataFrame(X, columns=['feature_1', 'feature_2', 'feature_3', 'feature_4'])
    df['target'] = y
    df.to_csv(f"{DATA_DIR}/new_data.csv", index=False)
    print("Wygenerowano nowe dane.")


def retrain_model(**kwargs):
    """Trenuje nowy model i zwraca jego ścieżkę oraz accuracy."""
    df = pd.read_csv(f"{DATA_DIR}/new_data.csv")
    X = df.drop("target", axis=1)
    y = df["target"]

    clf = RandomForestClassifier(random_state=42)
    clf.fit(X, y)

    # Walidacja
    preds = clf.predict(X)
    new_acc = accuracy_score(y, preds)
    print(f"Accuracy nowego modelu: {new_acc}")

    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    model_path = f"{MODELS_DIR}/rf_model_{timestamp}.pkl"
    joblib.dump(clf, model_path)

    kwargs['ti'].xcom_push(key='new_model_path', value=model_path)
    kwargs['ti'].xcom_push(key='new_model_acc', value=new_acc)


def validate_and_branch(**kwargs):
    ti = kwargs['ti']
    # Pobieramy dane o nowym modelu
    new_model_path = ti.xcom_pull(key='new_model_path', task_ids='retrain_and_validate_model')
    new_model_acc = ti.xcom_pull(key='new_model_acc', task_ids='retrain_and_validate_model')

    df = pd.read_csv(f"{DATA_DIR}/new_data.csv")
    X = df.drop("target", axis=1)
    y = df["target"]

    # Szukamy istniejącego modelu w folderze produkcyjnym
    prod_files = [f for f in os.listdir(PROD_MODELS_DIR) if f.endswith('.pkl')]

    if not prod_files:
        print("Brak modelu w produkcji.")
        return 'replace_in_production'

    latest_prod_model_path = os.path.join(PROD_MODELS_DIR, sorted(prod_files)[-1])
    old_model = joblib.load(latest_prod_model_path)

    old_preds = old_model.predict(X)
    old_model_acc = accuracy_score(y, old_preds)

    print(f"WALIDACJA: Stary ACC: {old_model_acc:.4f} vs Nowy ACC: {new_model_acc:.4f}")

    # Logika podmiany: nowy musi być lepszy
    if new_model_acc >= old_model_acc:
        print("Nowy model jest lepszy lub równy.")
        return 'replace_in_production'
    else:
        print("Stary model wciąż jest lepszy.")
        return 'keep_as_archive'


def replace_in_production(**kwargs):
    """Kopiuje nowy model do folderu produkcyjnego."""
    ti = kwargs['ti']
    new_model_path = ti.xcom_pull(key='new_model_path', task_ids='retrain_and_validate_model')
    filename = os.path.basename(new_model_path)
    prod_path = f"{PROD_MODELS_DIR}/{filename}"

    # Kopiujemy model
    shutil.copy2(new_model_path, prod_path)
    print(f"Model zaktualizowany w produkcji: {prod_path}")


default_args = {
    'owner': 'airflow',
    'start_date': datetime.datetime(2023, 1, 1),
}

with DAG('retrain_model_dag',
         default_args=default_args,
         schedule_interval='@daily',
         catchup=False) as dag:
    task_prepare_data = PythonOperator(
        task_id='prepare_data',
        python_callable=generate_dummy_data
    )

    task_retrain = PythonOperator(
        task_id='retrain_and_validate_model',
        python_callable=retrain_model
    )

    task_branch = BranchPythonOperator(
        task_id='validate_and_branch',
        python_callable=validate_and_branch
    )

    task_replace = PythonOperator(
        task_id='replace_in_production',
        python_callable=replace_in_production
    )

    task_archive = EmptyOperator(
        task_id='keep_as_archive'
    )

    task_prepare_data >> task_retrain >> task_branch
    task_branch >> task_replace
    task_branch >> task_archive