from pathlib import Path
import sys
import importlib.util
src_dir = Path(__file__).resolve().parents[1] / 'src'
module_path = src_dir / '03_ml_model' / 'train_churn_model.py'
spec = importlib.util.spec_from_file_location('train_churn_model', str(module_path))
tm = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tm)
ChurnModelTrainer = getattr(tm, 'ChurnModelTrainer')

# Minimal runner to exercise save_model() debug logging without full training
if __name__ == '__main__':
    cfg_path = Path(__file__).resolve().parents[1] / '00_setup' / 'connection_config.json'
    trainer = ChurnModelTrainer(config_path=str(cfg_path))
    # Minimal attributes required by save_model
    try:
        from sklearn.dummy import DummyClassifier
        import joblib
        trainer.model = DummyClassifier()
    except Exception:
        # fallback to a simple object
        class Dummy:
            pass
        trainer.model = Dummy()

    trainer.scaler = object()
    trainer.feature_columns = ['RECENCY', 'FREQUENCY']
    trainer.scaled_feature_columns = ['RECENCY_SCALED', 'FREQUENCY_SCALED']
    trainer.training_metadata = {'train_samples': 10}

    # Set model_path to repo models dir
    trainer.model_path = Path(str(Path(__file__).resolve().parents[1] / 'models'))
    trainer.model_path.mkdir(parents=True, exist_ok=True)

    model_dir = trainer.save_model('debug_churn_model')
    print('Saved model dir:', model_dir)
