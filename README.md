# Laboratorium 08 - Dynamiczne re-trenowanie modeli ML

**Wydział Telekomunikacji, Informatyki i Elektrotechniki**  
**Nowoczesne Technologie Przetwarzania Danych**

## Cel ćwiczenia
Celem ćwiczenia było poznanie procesu automatycznego re-trenowania modeli ML oraz harmonogramowania takich zadań przy użyciu Apache Airflow. Dodatkowo ćwiczenie obejmowało wersjonowanie modeli i automatyczną wymianę modeli na lepsze wersje.

---

# Wykonane zadania

## Zadanie 1: Konfiguracja środowiska Apache Airflow

Zainstalowano i skonfigurowano środowisko Apache Airflow z wykorzystaniem Dockera. Dodano wymagane biblioteki (`scikit-learn`, `pandas`, `joblib`) oraz uruchomiono interfejs webowy Airflow.

**Zrzut ekranu - Działający interfejs Airflow:**  
![Zadanie 1](zad1_airflow.png)

---

## Zadanie 2: Tworzenie DAG do automatycznego trenowania

Utworzono plik `retrain_model_dag.py`, który odpowiada za automatyczne trenowanie modelu. Proces obejmował:

1. Pobranie nowych danych,
2. Trenowanie modelu,
3. Sprawdzenie skuteczności modelu za pomocą Accuracy,
4. Zapis modelu z wersjonowaniem opartym o datę i godzinę.

**Zrzut ekranu - Poprawne wykonanie podstawowego DAG:**  
![Zadanie 2](zad2_dag.png)

---

## Zadanie 3: Warunkowa wymiana modelu

Rozbudowano proces o mechanizm porównujący nowy model z aktualnym modelem produkcyjnym. Wykorzystano `BranchPythonOperator`, który sprawdza wyniki obu modeli na tych samych danych.

- Jeśli nowy model osiąga lepszy lub taki sam wynik, zostaje zapisany jako nowy model produkcyjny.
- Jeśli jego wyniki są gorsze, model zostaje jedynie zapisany w archiwum.

**Zrzut ekranu - DAG z warunkowym rozgałęzieniem:**  
![Zadanie 3](zad3_dag.png)

---

# Wnioski

Podczas ćwiczenia udało się poprawnie przygotować proces automatycznego re-trenowania modeli z wykorzystaniem Apache Airflow. Zastosowane wersjonowanie modeli oraz mechanizm „Champion vs Challenger” pozwalają bezpiecznie aktualizować modele i zachować historię wcześniejszych wersji. Ćwiczenie pokazało również, jak ważna jest automatyzacja procesów w podejściu MLOps.