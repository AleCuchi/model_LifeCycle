from airflow import exceptions as ex
from os import listdir, getenv
from dotenv import load_dotenv
import pandas as pd

load_dotenv()

class Utils:
    def __init__(self):
        self.L_tmp_files = 'tmp_files'
        self.L_ext_task = 'extract_data'
        self.L_model_cols = 'modelo_x_y'
        self.L_tra_task = 'transform'
        self.L_models = 'model_creation'
        self.L_env_var = {
            "def_path": 'PATH_FILES'
        }

    def extract_data(self, **kwargs):
        path = getenv(self.L_env_var['def_path'])
        files = listdir(path)
        ti = kwargs['ti']
        file_tmp_list =[]
        for file in files:
            ext = file.split(".")[-1]
            file_name = "".join(file.split(".")[:-1])
            if ext.lower() == 'csv':
                df = pd.read_csv(file)
                file_tmp_path = f'./parquet/{file_name}.parquet'
                df.to_parquet(file_tmp_path)
                file_tmp_list.append(file_tmp_path)
        ti.xcom_push(key=self.L_ext_task, value=file_tmp_list)
        return True
    
    def transform(self, **kwargs):
        ti = kwargs['ti']
        files = ti.xcom_pull(task_id=self.L_ext_task)
        dict_cols = {}
        for file in files:
            # Place to transform user data
            dict_cols[file] = self.my_tra(file)
        ti.xcom_push(key=self.L_model_cols, value=dict_cols)
        return True

    @staticmethod    
    def my_tra(path:str) -> dict:
        df = pd.read_parquet(path)
        map_dict = {
            'Kecimen': 0,
            'Besni': 1
        }
        df['Class'] = df['Class'].map(map_dict)
        X_cols = list(df.drop(columns=['Class']).columns)
        y_col = 'Class'
        del df
        return {'x': X_cols, "y": y_col}
    
    def model_creation(self, **kwargs):
        from sklearn.tree import DecisionTreeClassifier
        from sklearn.model_selection import train_test_split
        from sklearn.metrics import accuracy_score, recall_score, f1_score
        import pickle
        ti = kwargs['ti']
        metadata_modelo = ti.xcom_pull(task_id=self.L_tra_task)[self.L_model_cols]
        for key in metadata_modelo:
            model = DecisionTreeClassifier()
            df = pd.read_parquet(key)
            X = df[metadata_modelo[key]['x']]
            Y = df[metadata_modelo[key]['y']]
            x_train, x_test, y_train, y_test = train_test_split(X,Y, test_size=0.2)
            model.fit(x_train, y_train)
            y_pred = model.preditc(x_test)
            metrics={
                'accuracy_score': accuracy_score(y_test, y_pred),
                'recall_score': recall_score(y_test, y_pred),
                'f1_score': f1_score(y_test, y_pred)
            }
            ti.xcom_push(key=key, value=metrics)
            pkl_path = key.replace('parquet', 'pkl')
            with open(pkl_path, 'wb') as pickle_file:
                pickle.dumps(model, pickle_file)
            del model
        
    
    def release_endpoint(self, **kwargs):
        pass




