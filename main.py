#from ast import pattern
#from opcode import hasconst
from ast import List
import os
import sys
#from tabnanny import check
#from turtle import Turtle
import pandas as pd
import numpy as np
import re
import DF_Tools
import File_tools
import RE_tools
from PyQt5.QtWidgets import (QApplication, QMainWindow, QPushButton, QVBoxLayout,
                           QHBoxLayout, QWidget, QTextEdit, QListWidget, QLabel, QMessageBox,
                           QDialog, QRadioButton, QButtonGroup, QDialogButtonBox, QListWidgetItem, QStyle, QMenu, QAction,
                           QFileDialog, QFormLayout, QLineEdit)
from PyQt5.QtGui import QCursor, QRegExpValidator
from PyQt5.QtCore import Qt, QRegExp, QSettings
import SAP_Connection
import SAP_Transactions
import SAP_Find_Field_Value
import DF_Tools
import Config.constants as constants
from RE_tools import RegularExpressionsTools
from typing import Tuple, Optional, Dict

from ConfigWindow import ConfigWindow, load_config_from_file

import logging

# Configurazione base del logging per tutta l'applicazione
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("app.log"),
        logging.StreamHandler()
    ]
)

# Logger specifico per questo modulo
logger = logging.getLogger("main").setLevel(logging.DEBUG)

class MainWindow(QMainWindow):
    def __init__(self):
        super().__init__()
        # Inizializza l'istanza di DataFrameTools come attributo della classe
        self.df_utils = DF_Tools.DataFrameTools()
        self.file_utils = File_tools.FileTools()
        self.re_utils = RE_tools.RegularExpressionsTools()
        # Inizializza l'interfaccia utente
        self.setWindowTitle("FL Validator")
        self.setGeometry(100, 100, 1000, 600)
        self.init_ui()
        # Carica la configurazione all'avvio e applica al modulo constants
        self.validation_config = load_config_from_file()
        for key, value in self.validation_config.items():
            if hasattr(constants, key):
                setattr(constants, key, value)
        # Ottiene il percorso della directory del file Python corrente
        self.current_dir = os.path.dirname(os.path.abspath(__file__))
        # Impostazioni persistenti (registro utente) usate per ricordare le ultime cartelle
        # utilizzate nelle finestre di apertura/salvataggio file
        self.settings = QSettings("FL_Checker_PY", "FL_Checker")
        # Definisco un dizionario da utilizzare per memorizzare i file di aggiornamento creati
        self.FileGenerated = {
            "Total_files": 0,
            "ZPMR_CONTROL_FL2": {"generated": False, "path": constants.file_ZPMR_FL_2_UpLoad},
            "ZPMR_CONTROL_FLn": {"generated": False, "path": constants.file_ZPMR_FL_n_UpLoad},
            "ZPMR_CTRL_ASS": {"generated": False, "path": constants.file_ZPMR_CTRL_ASS_UpLoad},
            "ZPM4R_GL_T_FL": {"generated": False, "path": constants.file_ZPMR_TECH_OBJ_UpLoad}
        }
        # -- Dataframe utilizzati nella classe --
        # df contenente la lista delle FL presenti nella finestra sinistra (le FL da verificare),
        # Viene modificato durante l'esecuzione inserendo nuove colonne per la verifica delle FL.
        self.df_FL = pd.DataFrame()
        # df contenente le linee guida e le relative espressioni regolari inerenti alla tecnologia delle FL.
        self.df_regex = pd.DataFrame()
        # df contenente il risultato della verifica delle espressioni regolari sulla lista delle FL
        self.df_result = pd.DataFrame()
        self.df_excel = pd.DataFrame()
        # Flag per indicare se i dati sono stati caricati da file Excel
        self.data_from_excel = False


    def init_ui(self):
        # Widget centrale
        central_widget = QWidget()
        self.setCentralWidget(central_widget)
        
        # Layout principale
        main_layout = QVBoxLayout(central_widget)
        
        # Layout orizzontale per i due pannelli
        content_layout = QHBoxLayout()
        
        # Pannello sinistro (TextEdit per clipboard)
        left_panel = QVBoxLayout()
        left_label = QLabel("Dati da Clipboard:")
        left_panel.addWidget(left_label)
        
        self.clipboard_area = QTextEdit()
        self.clipboard_area.setPlaceholderText("Incolla qui i dati (Ctrl+V)\n"
                                               "Ogni riga deve contenere una FL valida secondo le maschere definite.\n"
                                               "------------------------------\n"
                                               "Oppure carica da file Excel\n"
                                               "Il file deve contenere:\n"
                                               "- una colonna con intestazione 'FL' (o 'Sede tecnica') contenente le FL da verificare.\n"
                                               "- una colonna con intestazione 'Descriptions' (o 'Descrizione') contenente le descrizioni delle FL.\n"
                                               "------------------------------\n")
        
        left_panel.addWidget(self.clipboard_area)

        # Aggiungi il layout sinistro al layout orizzontale
        content_layout.addLayout(left_panel)
        
        # Pannello destro (ListView per log)
        right_panel = QVBoxLayout()
        right_label = QLabel("Log operazioni:")
        right_panel.addWidget(right_label)
        
        self.log_list = QListWidget()
        right_panel.addWidget(self.log_list)

        # Attiva il menu contestuale per il widget dei log
        self.log_list.setContextMenuPolicy(Qt.CustomContextMenu)
        self.log_list.customContextMenuRequested.connect(self.show_context_menu)        
        
        # Aggiungi il layout destro al layout orizzontale
        content_layout.addLayout(right_panel)
        
        # Aggiungi il layout dei contenuti al layout principale
        main_layout.addLayout(content_layout)
        
        # Layout per i bottoni
        button_layout = QHBoxLayout()

        # Stile comune per i bottoni con icone emoji
        button_style = """
            QPushButton {
                font-size: 14px;
                padding: 4px 10px;
            }
        """

        # Bottone Pulisci
        self.clear_button = QPushButton('🧹 Pulisci')
        self.clear_button.setStyleSheet(button_style)
        self.clear_button.clicked.connect(self.clear_windows)
        button_layout.addWidget(self.clear_button)

        # Bottone Apri Excel
        self.open_excel_button = QPushButton('📂 Apri Excel')
        self.open_excel_button.setStyleSheet(button_style)
        self.open_excel_button.clicked.connect(self.open_excel_file)
        button_layout.addWidget(self.open_excel_button)

        # Bottone Estrai
        self.extract_button = QPushButton('✅ Verifica')
        self.extract_button.setStyleSheet(button_style)
        self.extract_button.clicked.connect(self.extract_data)
        button_layout.addWidget(self.extract_button)

        # Bottone Upload
        self.upload_button = QPushButton('📤 Upload')
        self.upload_button.setStyleSheet(button_style)
        self.upload_button.clicked.connect(self.upload_data)
        self.upload_button.setEnabled(False)  # Disabilitato finché non implementato
        button_layout.addWidget(self.upload_button)

        # Bottone Crea file Sedi Tecniche
        self.create_st_button = QPushButton('🏭 Sedi Tecniche')
        self.create_st_button.setStyleSheet(button_style)
        self.create_st_button.clicked.connect(self.create_sedi_tecniche_file)
        self.create_st_button.setEnabled(False)  # Abilitato dopo la verifica dei dati
        button_layout.addWidget(self.create_st_button)

        # Bottone Configura
        self.config_button = QPushButton('⚙️ Configura')
        self.config_button.setStyleSheet(button_style)
        self.config_button.clicked.connect(self.config)
        button_layout.addWidget(self.config_button)

        # Aggiungi il layout dei bottoni al layout principale
        main_layout.addLayout(button_layout)
    
    # ----------------------------------------------------
    # Funzioni per mostrare un menu contestuale x copiare i dati
    # ----------------------------------------------------
    def show_context_menu(self, position):
        # Crea menu contestuale
        context_menu = QMenu()
        
        # Aggiungi l'azione "Copia"
        copy_action = QAction("Copia elemento", self)
        copy_action.triggered.connect(self.copy_selected_items)
        context_menu.addAction(copy_action)
        
        # Aggiungi l'azione "Copia tutto"
        copy_all_action = QAction("Copia tutto", self)
        copy_all_action.triggered.connect(self.copy_all_items)
        context_menu.addAction(copy_all_action)
        
        # Mostra il menu contestuale alla posizione corrente del cursore
        context_menu.exec_(QCursor.pos())

    def copy_selected_items(self):
        # Copia solo gli elementi selezionati
        selected_items = self.log_list.selectedItems()
        if selected_items:
            text = "\n".join(item.text() for item in selected_items)
            QApplication.clipboard().setText(text)
            print("Elementi selezionati copiati negli appunti")        

    def copy_all_items(self):
        # Copia tutti gli elementi
        all_items = []
        for i in range(self.log_list.count()):
            all_items.append(self.log_list.item(i).text())
        
        text = "\n".join(all_items)
        QApplication.clipboard().setText(text)
        print("Tutti gli elementi copiati negli appunti")        


    def log_message(self, message, icon_type='info'):
        """
        Aggiunge un messaggio al log con un'icona Qt
        """
        item = QListWidgetItem(message)
        
        # Imposta l'icona in base al tipo
        if icon_type == 'info':
            item.setIcon(self.style().standardIcon(QStyle.SP_MessageBoxInformation))
        elif icon_type == 'error':
            item.setIcon(self.style().standardIcon(QStyle.SP_MessageBoxCritical))
        elif icon_type == 'success':
            item.setIcon(self.style().standardIcon(QStyle.SP_DialogApplyButton))
        elif icon_type == 'warning':
            item.setIcon(self.style().standardIcon(QStyle.SP_MessageBoxWarning))
        elif icon_type == 'loading':
            item.setIcon(self.style().standardIcon(QStyle.SP_BrowserReload))
        
        self.log_list.addItem(item)
        self.log_list.scrollToBottom()
        QApplication.processEvents()


    """ 
        def log_message(self, message, icon_type='info'):
            
            #Aggiunge un messaggio al log con un'emoji come icona
            

            icons = {
                'info': '\U0001f604',
                'error': '❌',
                'success': '✅',
                'warning': '⚠️',
                'loading': '⏳'
            }  
            icon = icons.get(icon_type, '')
            self.log_list.addItem(f"{icon} {message}")
            self.log_list.scrollToBottom()
    """

    def log_risultato_differenze(self, nomeTabella, risultato):
        try:
            if not isinstance(risultato, list):
                raise TypeError(f"L'argomento 'risultato' deve essere di tipo list, anzichè {type(risultato)}")
            if risultato is not None:
                # Il risultato contiene elementi
                num_elementi = len(risultato)
                self.log_message(nomeTabella + " - Elementi non presenti: " + str(num_elementi), 'error')
                #tabella = self.crea_tabella(risultato)
                separatore = "; "
                tabella = ""
                for i in range(0, num_elementi, 10):
                    riga = risultato[i:i+10]
                    tabella += separatore.join(riga) + "\n"            
                self.log_message(tabella, 'warning')
            else:
                # Il risultato è None
                self.log_message(nomeTabella + ": Tutti gli elementi presenti", 'success')
        
        except Exception as e:
            raise Exception(f"Errore durante la stampa dei risultati: {str(e)}")      

    def clear_windows(self):
        # Reset delle aree visive
        self.clipboard_area.clear()
        self.log_list.clear()
        # Reset dello stato dei pulsanti
        self.extract_button.setEnabled(True)
        self.upload_button.setEnabled(False)
        self.create_st_button.setEnabled(False)
        # Reset dei DataFrame
        self.df_FL = pd.DataFrame()
        self.df_regex = pd.DataFrame()
        self.df_result = pd.DataFrame()
        self.df_excel = pd.DataFrame()
        # Reset dei flag e del dizionario file generati
        self.data_from_excel = False
        self.FileGenerated = {
            "Total_files": 0,
            "ZPMR_CONTROL_FL2": {"generated": False, "path": constants.file_ZPMR_FL_2_UpLoad},
            "ZPMR_CONTROL_FLn": {"generated": False, "path": constants.file_ZPMR_FL_n_UpLoad},
            "ZPMR_CTRL_ASS": {"generated": False, "path": constants.file_ZPMR_CTRL_ASS_UpLoad},
            "ZPM4R_GL_T_FL": {"generated": False, "path": constants.file_ZPMR_TECH_OBJ_UpLoad}
        }
        self.log_message("Finestre pulite")

    def validate_clipboard_data(self, data:list) -> Tuple[bool, Optional[pd.DataFrame]]:
        """
        Verifica che i dati incollati nella finestra di testo sinistra (clipboard_area) rispettino la maschera generica.
        Se ci sono righe non valide, le rimuove e restituisce un DataFrame con sole righe corrette.
        
        Args:
            None
        Returns:
            Tuple[bool, Optional[pd.DataFrame]]: 
                - bool: True se esistono dati validi, false se nessun dato è corretto
                - df: dataframe contenente le informazioni corrette (se presenti) altrimenti un df vuoto
            
        Raises:
            None
        """        

        df = pd.DataFrame()  # Inizializza il DataFrame vuoto
        valid_fl_list = []  # Lista temporanea per raccogliere le FL valide
        error_count = 0  # Contatore degli errori
            
        # Esempio di pattern regex per la validazione
        # utilizzo una maschera generica, dato che ancora non ho rilevato la tecnologia
        patterns = {
            'MaskGenerica': r'^(?:([A-Z0-9]{3})(?:-([A-Z0-9]{4})(?:-([A-Z0-9]{2})(?:-([A-Z0-9]{2,3})(?:-([A-Z0-9]{2,3})(?:-([A-Z0-9]{2}))?)?)?)?)?)?$',
            # aggiungere altre maschere se necessario
        }
        
        #lines = data.split('\n')
        # imposto una variabile per verificare che tutti gli elementi corrispondano alla maschera  anzichè terminare il ciclo al primo valore errato
        for i, line in enumerate(data, 1):
            if not line.strip():
                continue
                
            try:
                if not re.match(patterns['MaskGenerica'], line):
                    error_msg = (f"Errore riga {i}: la FL: {line} non rispetta le maschere FL")
                    self.log_message(error_msg, 'error')
                    error_count += 1
                else:
                    # Aggiungi alla lista temporanea
                    valid_fl_list.append(line.strip())                                  

            except Exception as e:
                self.log_message(f"Errore nel processare la riga {i}: {str(e)}", 'error')
                error_count += 1
        
        # Verifica che siano presenti dati nella lista temporeane
        if valid_fl_list:
            # Crea il DataFrame con i dati presenti nella lista temporanea
            df = pd.DataFrame({'FL': valid_fl_list})
            if (error_count == 0):        
                self.log_message("Validazione dati completata con successo", 'success')  
            else:
                self.log_message("Errore di validazione dei dati", 'error')
                if error_count == 1:
                    self.log_message(f"Rimossa {error_count} riga non valida", 'error')
                else:
                    self.log_message(f"Rimosse {error_count} righe non valide", 'error')
            return True, df
        else:
            return False, pd.DataFrame()

    def validate_Mask(self, technology, dataframe, nome_colonna_fl) -> bool:
        """ Valida i dati in base alla maschera specifica della tecnologia ricavata nei controlli precedenti """
        # Ottiene il nome del file che contiene le maschere di validazione
        file_Mask = constants.file_Mask
        
        # Cerca il pattern regex associato alla tecnologia specificata nel file delle maschere
        regex_pattern = self.file_utils.trova_valore(file_Mask, 
                                    valore_da_cercare=technology, 
                                    colonna_da_cercare="Tech", 
                                    colonna_da_restituire="Regex")
        
        # Verifica se è stato trovato un pattern regex per la tecnologia specificata
        if (regex_pattern == None):
            # Log di errore se non è stata trovata una maschera per la tecnologia
            self.log_message(f"Errore: Valore maschera per tecnologia {technology} non trovata", 'error')
            return False
        else:
            # Cerca la maschera associata alla tecnologia specificata nel file delle maschere
            regex_mask = self.file_utils.trova_valore(file_Mask, 
                                        valore_da_cercare=technology, 
                                        colonna_da_cercare="Tech", 
                                        colonna_da_restituire="Mask")
            # Verifica se è stata trovata una maschera valida per la tecnologia specificata
            try:
                compiled_regex = re.compile(regex_pattern)
                # La regex è valida
            except re.error as e:
                self.log_message(f"Errore nella regex: {str(e)}", 'error')
                return False
            
            # Log di successo se la maschera è stata trovata
            self.log_message(f"Mask: {technology} = {regex_mask}", 'success')
        
        # Itera su tutti i valori nella colonna FL del dataframe
        for valore in dataframe[nome_colonna_fl]:
            try:
                # Verifica se il valore corrente rispetta il pattern regex
                if not compiled_regex.match(valore):
                    # Crea un messaggio di errore dettagliato
                    error_msg = (f"Errore il valore {valore} non rispetta la maschera {regex_mask}")
                    # Log dell'errore
                    self.log_message(error_msg, 'error')
                    # Mostra una finestra di dialogo all'utente con l'errore
                    QMessageBox.warning(self, "Errore di Validazione", error_msg)
                    # Interrompe la validazione al primo errore trovato
                    return False                 
            except Exception as e:
                # Gestisce eventuali eccezioni durante il processo di validazione
                self.log_message(f"Errore nel processare il valore {valore}: {str(e)}", 'error')
                # Interrompe la validazione in caso di eccezione
                return False
                
        # Se tutti i valori rispettano la maschera, log di successo
        #self.log_message("Validazione maschera completata con successo", 'success')
        # Ritorna True per indicare che la validazione è avvenuta con successo
        return True

    def create_dataframe(self, df:pd.DataFrame) -> bool:
        """Crea un DataFrame dai dati della finestra di testo sinistra (clipboard_area) e aggiunge le colonne richieste"""
        try:
            
            # Aggiunge le colonne per i livelli e la lunghezza 
            df, error = self.df_utils.add_level_lunghezza(df, 'FL')
            if error is None:
                print("Aggiunta colonna lunghezza al DF delle FL")
                print(df)  # Funziona correttamente
            else:
                print(f"Si è verificato un errore: {error}")
                return False

            # Aggiunge la colonna <Check> per la verifica della presenza delle singole FL nelle tabelle globali
            df, error = self.df_utils.add_concatenated_column_FL(df, "Livello_6", "Livello_5", "Livello_4", "Livello_3", "FL_Lunghezza")
            if error is None:
                print("Aggiunta colonna check al DF delle FL")
                print(df)  # Funziona correttamente
            else:
                print(f"Si è verificato un errore: {error}")
                return False           
            # Memorizza il DataFrame
            self.df_FL = df
            
            # Log dei risultati
            self.log_message(f"DataFrame creato con successo: {len(df)} righe", 'success')
            """         
            self.log_message("\nStruttura del DataFrame:")
            self.log_message(f"Colonne: {list(df.columns)}")
            self.log_message("\nPrime righe del DataFrame:")
            for idx, row in df.head().iterrows():
                self.log_message(f"Riga {idx + 1}:")
                self.log_message(f"  FL: {row['FL']}")
                self.log_message(f"  Elementi: {row['1']} | {row['2']} | {row['3']} | {row['4']} | {row['5']} | {row['6']}")
                self.log_message(f"  Lunghezza: {row['FL_Lunghezza']}")
                self.log_message("---")
            """
                # Stampa anteprima del dataframe
            self.df_utils.analyze_data(self.df_FL)
            
            return True
            
        except Exception as e:
            self.log_message(f"Errore nella creazione del DataFrame: {str(e)}", 'error')
            return False       

    def VerificaParent(self) -> List: # utilizza self.df_FL
        """
        Crea un dizionario con 6 chiavi (1-6) a partire da un DataFrame
        che contiene le colonne 'FL' e 'FL_Lunghezza'.
        Verifica anche che ogni elemento del livello n abbia un genitore nel livello n-1.
        
        Parameters:
        df (pandas.DataFrame): DataFrame con colonne 'FL' e 'FL_Lunghezza'
        
        Returns:
        list: contenente gli elementi senza Parent
        """
        df = pd.DataFrame()
        df = self.df_FL.copy()

        # Verifica che il DataFrame contenga le colonne necessarie
        if 'FL' not in df.columns or 'FL_Lunghezza' not in df.columns:
            raise ValueError("Il DataFrame deve contenere le colonne 'FL' e 'FL_Lunghezza'")
        
        # Inizializza il dizionario con le 7 chiavi richieste
        dizionario = {
            1: [],
            2: [],
            3: [],
            4: [],
            5: [],
            6: []
        }
        # Funzione helper per aggiungere elementi univoci
        def append_unique(lista, elemento):
            if elemento not in lista:
                lista.append(elemento)
                return True
            return False          
        
        # Prima passa: popoliamo il dizionario in base alla lunghezza FL
        for i in range(1, 7):
            filtered_df = df[df['FL_Lunghezza'] == i]
            dizionario[i] = filtered_df['FL'].tolist()
        
        # Identificare gli elementi senza genitori corretti
        parent_mancanti = []
        
        # Seconda passa: controlliamo che ogni elemento abbia un genitore corretto
        for livello in range(2, 7):  # Partiamo dal livello 2 fino al 6
            # Per ogni elemento nel livello corrente
            for elemento in dizionario[livello][:]:  # Usiamo una copia della lista con [:]
                # Troviamo il potenziale genitore rimuovendo l'ultimo segmento
                ultima_occorrenza = elemento.rfind('-')
                if ultima_occorrenza != -1:
                    potenziale_genitore = elemento[:ultima_occorrenza]
                    
                    # Verifichiamo se il genitore è presente nel livello n-1
                    if potenziale_genitore not in dizionario[livello-1]:
                        # Se non è presente, lo spostiamo in NoParent
                        append_unique(parent_mancanti, potenziale_genitore)
 
        return parent_mancanti

    def check_livello3_solo_A0(self, df: pd.DataFrame) -> bool:
        """
        Verifica se la colonna 'Livello_3' del DataFrame contiene esclusivamente il valore 'A0',
        escludendo le stringhe vuote e i valori nulli.

        Parameters:
            df (pd.DataFrame): DataFrame contenente la colonna 'Livello_3'

        Returns:
            bool: True se tutti i valori non nulli/vuoti sono 'A0', False altrimenti
        """
        if 'Livello_3' not in df.columns:
            self.log_message("La colonna 'Livello_3' non esiste nel DataFrame", 'error')
            return False

        # Filtra escludendo valori nulli e stringhe vuote
        valori = df['Livello_3'].dropna()
        valori = valori[valori.astype(str).str.strip() != '']

        if valori.empty:
            self.log_message("La colonna 'Livello_3' non contiene valori validi", 'warning')
            return False

        # Verifica che tutti i valori rimanenti siano 'A0'
        solo_A0 = (valori.astype(str).str.strip() == 'A0').all()

        if not solo_A0:
            valori_diversi = valori[valori.astype(str).str.strip() != 'A0'].unique()
            self.log_message(
                f"Livello_3 contiene valori diversi da 'A0': {', '.join(str(v) for v in valori_diversi)}",
                'warning'
            )

        return solo_A0

    def check_duplicati(self) -> Tuple[bool, Optional[pd.DataFrame]]:
        """
        Verifica la presenza di duplicati nella colonna FL e restituisce un DataFrame filtrato.
        
        Args:
            df: DataFrame da verificare
            
        Returns:
            Tuple[bool, Optional[pd.DataFrame]]: 
                - bool: True se non ci sono duplicati, False se ci sono
                - DataFrame: DataFrame originale se non ci sono duplicati, 
                            DataFrame filtrato con valori univoci se ci sono duplicati
        """
        df = pd.DataFrame()
        df = self.df_FL.copy()
        # Verifica se ci sono valori duplicati
        if df['FL'].duplicated().any():
            # Ci sono duplicati
            duplicate_count_FL = df['FL'].duplicated().sum()
            
            # Trova i valori duplicati
            duplicate_values = df['FL'][df['FL'].duplicated(keep=False)]
            duplicate_values_unique = duplicate_values.unique()
            
            # Formatta il messaggio di errore con i valori duplicati
            duplicate_values_str = "\n".join([str(val) for val in duplicate_values_unique])
            
            self.log_message(f"Errore: Trovati {duplicate_count_FL} valori duplicati nella colonna FL.\nValori duplicati:\n{duplicate_values_str}", 'error')
            
            # Crea DataFrame filtrato mantenendo solo la prima occorrenza di ogni valore
            df_filtered = df.drop_duplicates(subset=['FL'], keep='first').reset_index(drop=True)
            
            # Log del numero di righe rimosse
            rows_removed = len(df) - len(df_filtered)
            self.log_message(f"Rimosse {rows_removed} righe duplicate. DataFrame filtrato contiene {len(df_filtered)} righe univoche.", 'warning')
            
            return False, df_filtered # Restituisco il dataframe filtrato contenente solo i valori univoci
        
        else:
            # Tutti i valori sono univoci
            self.log_message("Check: Valori nella colonna FL univoci", 'success')
            return True, df
        
    def check_linee_guida(self, tech_code: str) -> bool:
        """         
        Verifica le linee guida in base alla tecnologia specificata.
        Crea un DataFrame con le espressioni regolari e verifica le FL.
        Utilizza le variabili di istanza self.df_FL, self.df_regex e memorizza il risultato in self.df_result.
        """
        df = pd.DataFrame()
        df = self.df_FL.copy()
        
    ### Tecnologia GEO ###
        # Può contenere codice tecnologia U oppure R
        # Li considero in modo differente per non aumentare la complessità nella parte di generazione dei file di aggiornamento delle tabelle globali.
        if tech_code == 'G':
            # Creo una lista con i file delle guideLine da utilizzare per la tecnologia
            File_guideLine_list = [constants.file_FL_Geo]
            # Definisco il dizionario di regex            
            regex_dict = {# 00 è presente al terzo livello della guideline
                'SubStation': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-0A'],
                'Common': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-00']
            }        
        
        elif tech_code == 'U':
            # Creo una lista con i file delle guideLine da utilizzare per la tecnologia
            File_guideLine_list = [constants.file_FL_Geo_Teleriscaldamento]
            # Definisco il dizionario di regex            
            regex_dict = {# queste parti non vengono in realtà utilizzate ma sono mantenute per uniformità con le altre tecnologie
                'SubStation': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-0A'],
                'Common': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-00']
            }
        
        elif tech_code == 'R':
            # Creo una lista con i file delle guideLine da utilizzare per la tecnologia
            File_guideLine_list = [constants.file_FL_Geo_Reti]
            # Definisco il dizionario di regex            
            regex_dict = {# queste parti non vengono in realtà utilizzate ma sono mantenute per uniformità con le altre tecnologie
                'SubStation': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-0A'],
                'Common': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-00']
            }                     

    ### Tecnologia CAS ###
        elif tech_code == 'K':
            # Creo una lista con i file delle guideLine da utilizzare per la tecnologia
            File_guideLine_list = [constants.file_FL_C_SubStation]
            # Definisco il dizionario di regex
            regex_dict = { # la parte 'Common' non viene in realtà utilizzata per la tecnologia Cas ma viene mantenuta per uniformità
                'SubStation': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-0A'],
                'Common': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-00',r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-0E',r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-WE',r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-ZE']
            }       

    ### Tecnologia BESS ###
        elif tech_code == 'E':
            # Creo una lista con i file delle guideLine da utilizzare per la tecnologia
            File_guideLine_list = [constants.file_FL_B_SubStation, constants.file_FL_Bess]
            # Definisco il dizionario di regex
            regex_dict = {
                'SubStation': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-0A'],
                'Common': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-00',r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-0E',r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-WE',r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-ZE']
            }

        
    ### Tecnologia WIND ###
        elif tech_code == 'W':
            # Creo una lista con i file delle guideLine da utilizzare per la tecnologia
            File_guideLine_list = [constants.file_FL_W_SubStation, constants.file_FL_Wind]
            # Definisco il dizionario di regex            
            regex_dict = {
                'SubStation': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-0A'],
                'Common': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-00']
            }             

        
    ### Tecnologia SOLARE ###
        elif tech_code == 'S':
            # Creo una lista con i file delle guideLine da utilizzare come base per la tecnologia solare
            File_guideLine_list = [constants.file_FL_S_SubStation, constants.file_FL_Solar_Common]
            # Definisco il dizionario di regex                    
            regex_dict = {
                'SubStation': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-0A'],
                'Common': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-00',r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-ZZ',r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-9Z']
            }            
            # Verifico se la lista contiene solo elementi con Livello_3 uguale ad 0A
            # se è vero allora non è necessatio selezionare la tecnologia inverter
            if not(self.check_livello3_solo_0A(df)):
                # Apri la finestra di dialogo per selezionare il tipo di inverter
                self.log_message("Selezione il tipo inverter...", 'info')
                dialog = InverterSelectionDialog(self)
                if dialog.exec_() == QDialog.Accepted:
                    inverter_type = dialog.get_selected_inverter_type()
                    self.log_message(f"Tipo di inverter selezionato: {inverter_type}", 'success')                    
                    # Aggiungi il file specifico per il tipo di inverter selezionato
                    if inverter_type == "Central Inverter":
                        File_guideLine_list.append(constants.file_FL_Solar_CentralInv)
                    elif inverter_type == "String Inverter":
                        File_guideLine_list.append(constants.file_FL_Solar_StringInv)
                    elif inverter_type == "Inverter Module":
                        File_guideLine_list.append(constants.file_FL_Solar_InvModule)
                else:
                    # L'utente ha annullato la selezione dell'inverter
                    self.log_message("Selezione tipo inverter annullata", 'warning')
                    self.extract_button.setEnabled(True)
                    return False
            else:
                self.log_message("La lista contiene solo elementi di sottostazione...", 'info')
            
        
    ### Tecnologia HYDRO ###
        elif tech_code == 'H':
            # Creo una lista con i file delle guideLine da utilizzare per la tecnologia
            File_guideLine_list = [constants.file_FL_Hydro]
            # Definisco il dizionario di regex                    
            regex_dict = {
                'SubStation': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-0A'],
                'Common': [r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-00',r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-ZZ',r'^[a-zA-Z]{3}-[a-zA-Z0-9]{4}-9Z']
            }             
        else:
            self.log_message("Errore: Tecnologia non riconosciuta", 'error')
            return False

        # Genera un unico DataFrame con le espressioni regolari a partire dai file di regole e la lista delle guideLine
        try:
            self.df_regex = RegularExpressionsTools.Make_DF_RE_list(constants.file_Rules, File_guideLine_list)
        except Exception as e:
            print(f"Errore durante il processing dei file: {str(e)}")
    
        print("#----------- df_regex ---------#")
        print(self.df_regex)
        # salvo il df in un file csv
        self.df_regex.to_csv('df_re_completo.csv', index=False)
        
        """ 
        Creo un Dizionario contenente i DataFrame filtrati con le chiavi contenute 
        in regex_dict originali più una chiave 'Others' per le righe che non corrispondono a nessun pattern
        """
        try:
            # Eseguiamo la verifica
            self.df_result = RegularExpressionsTools.verifica_fl_con_regex_per_categorie(df, self.df_regex, regex_dict)
            
            # Stampiamo i risultati
            print(f"\nRisultati della verifica: df_result = {len(self.df_result)} righe | df = {len(df)} righe")
            print(self.df_result)
            
        except Exception as e:
            print(f"Errore nell'esecuzione: {str(e)}")   
    
        # salvo il df in un file csv
        self.df_result.to_csv('df_result_completo.csv', index=False)
        print(self.df_result)

        # Trova le FL non valide
        fl_non_valide = self.df_result[self.df_result['Check_Result'] != True]['FL'].tolist()

        # Mostra la lista delle FL non valide
        if fl_non_valide:
            # Mostra il numero di FL non valide
            # Mostra il numero di FL non valide con singolare o plurale
            self.log_message(f"Errore: {len(fl_non_valide)} FL non valid{'a' if len(fl_non_valide) == 1 else 'e'}:", 'error')
            #self.log_message(f"{"FL non valida" if len(fl_non_valide) == 1 else "Lista delle FL non valide"}:", 'warning')
            for fl in fl_non_valide:
                # Ottieni il messaggio di errore specifico per questa FL
                error_msg = self.df_result[self.df_result['FL'] == fl]['Check_Result'].values[0]
                self.log_message(f"{fl}: {error_msg}", 'warning')
            return False
        else:
            self.log_message("Check: Guide Line", 'success')
            return True
        
    def check_livello3_solo_0A(self, df: pd.DataFrame) -> bool:
        """
        Verifica se la colonna 'Livello_3' del DataFrame contiene esclusivamente il valore '0A',
        escludendo le stringhe vuote e i valori nulli.

        Parameters:
            df (pd.DataFrame): DataFrame contenente la colonna 'Livello_3'

        Returns:
            bool: True se tutti i valori non nulli/vuoti sono '0A', False altrimenti
        """
        if 'Livello_3' not in df.columns:
            self.log_message("La colonna 'Livello_3' non esiste nel DataFrame", 'error')
            return False

        # Filtra escludendo valori nulli e stringhe vuote
        valori = df['Livello_3'].dropna()
        valori = valori[valori.astype(str).str.strip() != '']

        # if valori.empty:
        #     self.log_message("La colonna 'Livello_3' non contiene valori validi", 'warning')
        #     return False

        # Verifica che tutti i valori rimanenti siano '0A'
        solo_0A = (valori.astype(str).str.strip() == '0A').all()

        # if not solo_0A:
        #     valori_diversi = valori[valori.astype(str).str.strip() != '0A'].unique()
        #     self.log_message(
        #         f"Livello_3 contiene valori diversi da '0A': {', '.join(str(v) for v in valori_diversi)}",
        #         'warning'
        #     )

        return solo_0A
        

    # ----------------------------------------------------
    # Routine associata al tasto <Estrai Dati>
    # ----------------------------------------------------
    def extract_data(self):

        # disabilito il tasto
        self.extract_button.setEnabled(False)
        # Inizializzo la struttura dati per la memorizzazione dei file prodotti 
        self.FileGenerated["Total_files"] = 0
        self.FileGenerated["ZPMR_CONTROL_FL2"]["generated"] = False
        self.FileGenerated["ZPMR_CONTROL_FLn"]["generated"] = False
        self.FileGenerated["ZPMR_CTRL_ASS"]["generated"] = False
        self.FileGenerated["ZPM4R_GL_T_FL"]["generated"] = False

        # Creo un dizionario per memorizzare i risultati dei test
        check_results = {
            "Check_validazione": False,
            "Check_univoci": False,
            "Check_duplicati": False,
            "Check_country": False,
            "Check_tecnologia": False,
            "Check_mask": False,
            "Check_parent": False,
            "Check_lineeGuida": False,
            "Check_TabGlobaliSAP": False
        }

        # ----------------------------------------------------
        # Leggo i dati presenti nella finestra di testo sinistra (clipboard_area)
        # ----------------------------------------------------          
        data = self.clipboard_area.toPlainText().strip().split('\n')
        data = [line.strip() for line in data if line.strip()]  # Rimuove linee vuote
        # Verifica se ci sono dati
        if not data:
            self.log_message(f"Non sono presenti dati", 'error')
            QMessageBox.warning(self, "Attenzione", "Inserire i dati nella finestra di sinistra prima di procedere.")
            return
        else:
            self.log_message(f"Dati presenti: {len(data)} righe", 'info')
            
        
        # Creazione DataFrame con i dati incollati, con una colonna unica 'FL' contenente tutte le informazioni
        df = pd.DataFrame({'FL': data})

        # ----------------------------------------------------
        # Validazione dati con maschera generica
        # ----------------------------------------------------        

        if constants.Check_validazione:
            # Verifico che i dati incollati rispettino la maschera generica
            check_results["Check_validazione"], df =  self.validate_clipboard_data(data)
            if not check_results["Check_validazione"]:
                self.log_message("Errore: Nessun dato valido da processare", 'error')
                return     

        # ----------------------------------------------------
        # Creo il DF self.df_FL con i dati ottenuti dalla validazione
        # ----------------------------------------------------

        if not self.create_dataframe(df):
            return

        # ----------------------------------------------------
        # Verifico univocità codice tecnologia
        # ----------------------------------------------------        

        # Verifica se tutte le FL hanno lo stesso codice tecnologia (terzo carattere del primo segmento)
        unique_values_tech = self.df_FL['Livello_1'].str[2].nunique()  # restituisce il numero di valori unici in una colonna.
        if unique_values_tech > 1:  # più di un valore unico riscontrato
            # Ci sono valori diversi
            different_values_tech = self.df_FL['Livello_1'].str[2].unique()
            different_values_tech_str = "\n".join([str(val) for val in different_values_tech])
            
            self.log_message(f"Errore: Trovati {unique_values_tech} valori diversi di tecnologia.\nValori diversi:\n{different_values_tech_str}", 'error')
            return
        else:
            # Tutti i valori sono uguali (univoci)
            self.log_message("Check: Tutti i valori di tecnologia sono uguali", 'success')        

        # ----------------------------------------------------
        # Verifico che i dati della prima e seconda colonna siano univoci
        # ----------------------------------------------------

        if constants.Check_univoci:
            # Verifica se tutti i valori sono uguali in Livello_1
            unique_values_lev1 = self.df_FL['Livello_1'].nunique()  # restituisce il numero di valori unici in una colonna.
            if unique_values_lev1 > 1:  # più di un valore unico riscontrato
                # Ci sono valori diversi
                different_values_lev1 = self.df_FL['Livello_1'].unique()
                different_values_str_lev1 = "\n".join([str(val) for val in different_values_lev1])
                
                self.log_message(f"Errore: Trovati {unique_values_lev1} valori diversi nella prima colonna.\nValori diversi:\n{different_values_str_lev1}", 'error')
                return
            else:
                # Tutti i valori sono uguali (univoci)
                self.log_message("Check: Tutti i valori nella prima colonna sono uguali", 'success')
            
            # Verifica se tutti i valori sono uguali in Livello_2, esclusi i valori con FL_Lunghezza < 1
            # Crea un subset del DataFrame con solo le righe in cui FL_Lunghezza > 1
            filtered_df = self.df_FL[self.df_FL['FL_Lunghezza'] > 1]
            # Verifica se ci sono righe che soddisfano la condizione
            if not filtered_df.empty:
                # Verifica se tutti i valori sono uguali in Livello_2 (solo per le righe filtrate)
                unique_values_lev2 = filtered_df['Livello_2'].nunique()
                if unique_values_lev2 > 1:
                    # Ci sono valori diversi
                    different_values_lev2 = filtered_df['Livello_2'].unique()
                    different_values_str_lev2 = "\n".join([str(val) for val in different_values_lev2])
                    
                    self.log_message(f"Errore: Trovati {unique_values_lev2} valori diversi nella seconda colonna.\nValori diversi:\n{different_values_str_lev2}", 'error')
                    return
                else:
                    # Tutti i valori sono uguali (univoci)
                    self.log_message("Check: Tutti i valori nella seconda colonna sono uguali", 'success')
            else:
                # Non ci sono righe con FL_Lunghezza > 1
                self.log_message("Check: Nessuna riga con FL_Lunghezza > 1, controllo sulla seconda colonna non necessario", 'info')
                return

        # ----------------------------------------------------
        # Verifico che non ci siano valori duplicati nella lista delle FL
        # ----------------------------------------------------

        if constants.Check_duplicati:
            check_results["Check_duplicati"], self.df_FL = self.check_duplicati() # applico il metodo alla variabile di istanza self.df_FL
            
        # ----------------------------------------------------
        # ricavo codice Country 
        # ----------------------------------------------------
        if constants.Check_country:
            file_country = constants.file_Country
            country_code = self.df_utils.get_first_two_chars(self.df_FL, "Livello_1")
            if (country_code == None):
                self.log_message("Errore: Valore country code non trovato", 'error')
                return
            description_country = self.file_utils.trova_valore(file_country, 
                                        valore_da_cercare=country_code, 
                                        colonna_da_cercare="Country", 
                                        colonna_da_restituire="Description")
            if (description_country == None):
                self.log_message("Errore: Valore country non trovato", 'error')
                return
            else:
                self.log_message(f"Check: Country = {description_country}", 'success')

        # ----------------------------------------------------    
        # ricavo codice Tecnologia
        # ----------------------------------------------------
        if constants.Check_tecnologia:
            file_tech = constants.file_Tech
            tech_code = self.df_utils.get_last_char(self.df_FL, "Livello_1")
            if (tech_code == None):
                self.log_message("Errore: Valore tecnologia code non trovato", 'error')
                return

            description_techno = self.file_utils.trova_valore(file_tech, 
                                        valore_da_cercare=tech_code, 
                                        colonna_da_cercare="Code", 
                                        colonna_da_restituire="Description")
            if (description_techno == None):
                self.log_message("Errore: Valore tecnologia non trovato", 'error')
                return
            else:
                self.log_message(f"Check: Techno = {description_techno}", 'success')

        # ----------------------------------------------------    
        # verifico coerenza con la maschera della tecnolgia
        # ----------------------------------------------------
        if constants.Check_mask:
            # Verifica se la tecnologia è stata trovata
            if (description_techno == None):
                self.log_message("Errore: Valore tecnologia non trovato", 'error')
                return
            else:
                # Verifica se la maschera è valida per la tecnologia
                if not self.validate_Mask(tech_code, self.df_FL, "FL"):
                    self.log_message("Errore nella verifica maschera della tecnologia", 'error')
                    return
                else:
                    self.log_message("Check: Verifica maschera della tecnologia", 'success')

        # ----------------------------------------------------    
        # verifico i parent
        # ----------------------------------------------------
        if constants.Check_parent:        
            try:
                NoParentList = self.VerificaParent() # applico il metodo alla variabile di istanza self.df_FL
                if not NoParentList:
                    self.log_message("Check: Verifica Parent", 'success')
                else:
                    self.log_message(f"Errore: {len(NoParentList)} Parent mancant{'e' if len(NoParentList) == 1 else 'i'}.", 'error')
                for element in NoParentList:
                    # Ottieni il messaggio di dettaglio
                    self.log_message(f"Parent: {element} mancante.", 'warning')
                    
            except Exception as e:
                print(f"Errore durante la verifica dei parent: {str(e)}")
                return 
       
        # ----------------------------------------------------    
        # verifico con linee guida in base alla tecnologia
        # ----------------------------------------------------
        if constants.Check_lineeGuida:
            # Verifico le line guida, in base alla tecnologia rilevata, sulla lista delle FL.
            # Restituisco True se tutte le FL sono corrette, False altrimenti.
            # Utilizzo la variabile di istanza self.df_FL per leggere la lista delle Fl e memorizzo il risultato nel dataframe self.df_result
            check_results["Check_lineeGuida"] = self.check_linee_guida(tech_code)
            # Se la verifica delle linee guida non è andata a buon fine, non proseguo con la verifica delle tabelle globali in SAP
            if not check_results["Check_lineeGuida"]:
                self.log_message("Errore nella verifica delle linee guida", 'error')
                return
      
        # ----------------------------------------------------
        # verifico tabella globali in SAP
        # ----------------------------------------------------
        if constants.Check_TabGlobaliSAP:
            # Verifico se sono in modalità debug o no
            if constants.DEBUG_MODE:
                # In modalità debug, non estraggo i dati da SAP ma utilizzo quelli salvati in precedenza
                self.log_message("Modalità debug attiva: leggo i dati da file", 'warning')
                # Lista dei nomi dei DataFrame da caricare
                df_list = [
                    "df_ZPMR_CTRL_ASS",
                    "df_ZPM4R_GL_T_FL",
                    "df_ZPMR_CONTROL_FL2_pivot",
                    "df_ZPMR_CONTROL_FL1_pivot"
                ]
                dfs, error = self.df_utils.load_dataframes_from_csv(df_list)
                # Verifica del risultato
                if dfs:
                    print(f"File SAP caricati correttamente")
                    # Estrai i DataFrame in variabili separate
                    df_ZPMR_CONTROL_FL1_pivot = dfs["df_ZPMR_CONTROL_FL1_pivot"]        
                    df_ZPMR_CONTROL_FL2_pivot = dfs["df_ZPMR_CONTROL_FL2_pivot"]                        
                    df_ZPMR_CTRL_ASS = dfs["df_ZPMR_CTRL_ASS"]
                    df_ZPM4R_GL_T_FL = dfs["df_ZPM4R_GL_T_FL"]

                    self.log_message("File SAP caricati correttamente!", 'success')
                elif error is not None:
                    print(f"Si è verificato un errore nel caricamento dei file: {error}")
                    self.log_message("Errore nel caricamento dei file SAP", 'error')

            else:
                # altrimenti estraggo i dati da SAP
                self.log_message("Avvio estrazione...")
                try:
                    with SAP_Connection.SAPGuiConnection() as sap:
                        if sap.is_connected():
                            session = sap.get_session()
                            if session:
                                self.log_message("Connessione SAP attiva", 'success')
                                extractor = SAP_Transactions.SAPDataExtractor(session)
                                self.log_message("Estrazione dati tabella ZPMR_CONTROL_FL1", 'loading')
                                string_ZPMR_CONTROL_FL1 = extractor.extract_ZPMR_CONTROL_FL1(tech_code)
                                
                                self.log_message("Estrazione dati tabella ZPMR_CONTROL_FL2", 'loading')
                                string_ZPMR_CONTROL_FL2 = extractor.extract_ZPMR_CONTROL_FL2(tech_code)                        
                                
                                self.log_message("Estrazione dati tabella ZPM4R_GL_T_FL", 'loading')
                                string_ZPM4R_GL_T_FL = extractor.extract_ZPM4R_GL_T_FL(tech_code)
                                
                                self.log_message("Estrazione dati tabella ZPMR_CTRL_ASS", 'loading')
                                string_ZPMR_CTRL_ASS = extractor.extract_ZPMR_CTRL_ASS(tech_code)
                                
                                self.log_message("Estrazione completata con successo", 'success')
                        else:
                            self.log_message("Connessione SAP NON attiva", 'error')
                            return
                except Exception as e:
                    self.log_message(f"Estrazione dati SAP: Errore: {str(e)}", 'error')
                    return           
                # ------------estrazione SAP completata---------------
                try:
                # ----------------------------------------------------
                # creo DF per ZPMR_CONTROL_FL1
                # ----------------------------------------------------
                    # Pulisce i nomi delle colonne
                    df_ZPMR_CONTROL_FL1 = self.df_utils.clean_data(string_ZPMR_CONTROL_FL1)

                    # Verifica che il DataFrame sia valido
                    if not(self.df_utils.check_dataframe(df_ZPMR_CONTROL_FL1, name="ZPM4R_GL_T_FL1")):
                        print("Errore nella verifica del DataFrame")
                        sys.exit(1)
                    else:
                        # Stampa anteprima del dataframe
                        self.df_utils.analyze_data(df_ZPMR_CONTROL_FL1)
                    # creo un nuovo DF facendo pivot sulla colonna <Liv.Sede>
                    try:
                        df_ZPMR_CONTROL_FL1_pivot = self.df_utils.pivot_hierarchy(df_ZPMR_CONTROL_FL1, "Valore Livello", "Liv.Sede")
                        # Se il risultato è un df vuoto allora crea un df con le sole colonne necessarie a finalizzare la creazione di tabelle di aggiornamento.
                        if df_ZPMR_CONTROL_FL1_pivot.empty and len(df_ZPMR_CONTROL_FL1_pivot.columns) == 0:
                            print(f"Attenzione: il pivot del df_ZPMR_CONTROL_FL1 ha prodotto un DataFrame vuoto. Creo un DataFrame con le sole colonne necessarie.", 'warning')
                            df_ZPMR_CONTROL_FL1_pivot = pd.DataFrame(columns=["Livello_","Livello_1","Livello_2"])
                        # Garantisco la presenza di tutte le colonne livello, anche se assenti nei dati SAP
                        df_ZPMR_CONTROL_FL1_pivot, error = self.df_utils.ensure_columns(df_ZPMR_CONTROL_FL1_pivot, ["Livello_1", "Livello_2"])
                    except Exception as e:
                        print(f"Errore: {e}")
                    # Stampa anteprima del dataframe
                    print("---- Stampa df: df_ZPMR_CONTROL_FL1_pivot ----")
                    print(df_ZPMR_CONTROL_FL1_pivot)
                    ## ------------Salvo il DF in un file---------------
                    nome_file = os.path.join(constants.A_ScriptDir, "df_ZPMR_CONTROL_FL1_pivot") + ".csv"
                    result, error = self.df_utils.save_dataframe_to_csv(df_ZPMR_CONTROL_FL1_pivot, 
                                                                        nome_file)
                    # Verifica del risultato
                    if result is True:
                        print(f"File {nome_file} salvato correttamente")
                        self.log_message("File " + nome_file + " creato correttamente!", 'success')
                    elif error is not None:
                        print(f"Si è verificato un errore nella creazione del file: " + nome_file + ": {error}")
                        self.log_message("Errore nella creazione del file: " + nome_file, 'error')
                # ----------------------------------------------------
                # creo DF per ZPMR_CONTROL_FL2
                # ----------------------------------------------------
                    # Pulisce i nomi delle colonne
                    df_ZPMR_CONTROL_FL2 = self.df_utils.clean_data(string_ZPMR_CONTROL_FL2)
                    # Verifica che il DataFrame sia valido
                    if not(self.df_utils.check_dataframe(df_ZPMR_CONTROL_FL2, name="ZPM4R_GL_T_FL2")):
                        print("Errore nella verifica del DataFrame")
                        sys.exit(1)
                    else:
                        # Stampa anteprima del dataframe
                        self.df_utils.analyze_data(df_ZPMR_CONTROL_FL2)
                    # creo un nuovo DF facendo pivot sulla colonna <Liv.Sede>
                    try:
                        df_ZPMR_CONTROL_FL2_pivot = self.df_utils.pivot_hierarchy(df_ZPMR_CONTROL_FL2, "Valore Livello", "Liv.Sede")
                        # Se il risultato è un df vuoto allora crea un df con le sole colonne necessarie a finalizzare la creazione di tabelle di aggiornamento.
                        if df_ZPMR_CONTROL_FL2_pivot.empty and len(df_ZPMR_CONTROL_FL2_pivot.columns) == 0:
                            print(f"Attenzione: il pivot del df_ZPMR_CONTROL_FL1 ha prodotto un DataFrame vuoto. Creo un DataFrame con le sole colonne necessarie.", 'warning')
                            df_ZPMR_CONTROL_FL2_pivot = pd.DataFrame(columns=["Livello_3","Livello_4","Livello_5","Livello_6"])
                        # Garantisco la presenza di tutte le colonne livello, anche se assenti nei dati SAP
                        df_ZPMR_CONTROL_FL2_pivot, error = self.df_utils.ensure_columns(df_ZPMR_CONTROL_FL2_pivot, ["Livello_3", "Livello_4", "Livello_5", "Livello_6"])
                    except Exception as e:
                        print(f"Errore: {e}")
                    # Stampa anteprima del dataframe
                    print("---- Stampa df: df_ZPMR_CONTROL_FL2_pivot ----")
                    print(df_ZPMR_CONTROL_FL2_pivot)
                    ## ------------Salvo il DF in un file---------------
                    nome_file = os.path.join(constants.A_ScriptDir, "df_ZPMR_CONTROL_FL2_pivot") + ".csv"
                    result, error = self.df_utils.save_dataframe_to_csv(df_ZPMR_CONTROL_FL2_pivot, 
                                                                        nome_file)
                    # Verifica del risultato
                    if result is True:
                        print(f"File {nome_file} salvato correttamente")
                        self.log_message("File " + nome_file + " creato correttamente!", 'success')
                    elif error is not None:
                        print(f"Si è verificato un errore nella creazione del file: " + nome_file + ": {error}")
                        self.log_message("Errore nella creazione del file: " + nome_file, 'error')                    
                # ----------------------------------------------------
                # creo DF per ZPM4R_GL_T_FL
                # ----------------------------------------------------
                    # Pulisce i nomi delle colonne
                    df_ZPM4R_GL_T_FL = self.df_utils.clean_data(string_ZPM4R_GL_T_FL)
                    # Verifica che il DataFrame sia valido
                    if not(self.df_utils.check_dataframe(df_ZPM4R_GL_T_FL, name="ZPM4R_GL_T_FL")):
                        print("Errore nella verifica del DataFrame")
                        sys.exit(1)
                    else:
                        # Aggiunge la colonna per la verifica
                        df_ZPM4R_GL_T_FL = self.df_utils.add_concatenated_column_SAP(df_ZPM4R_GL_T_FL, "Valore Livello", "Valore Liv. Superiore", "Valore Liv. Superiore_1", "Liv.Sede")
                        # Stampa anteprima del dataframe
                        print("---- Stampa df: df_ZPM4R_GL_T_FL ----")                
                        print(df_ZPM4R_GL_T_FL)                
                        ## ------------Salvo il DF in un file---------------
                        nome_file = os.path.join(constants.A_ScriptDir, "df_ZPM4R_GL_T_FL") + ".csv"
                        result, error = self.df_utils.save_dataframe_to_csv(df_ZPM4R_GL_T_FL, 
                                                                            nome_file)
                        # Verifica del risultato
                        if result is True:
                            print(f"File {nome_file} salvato correttamente")
                            self.log_message("File " + nome_file + " creato correttamente!", 'success')
                        elif error is not None:
                            print(f"Si è verificato un errore nella creazione del file: " + nome_file + ": {error}")
                            self.log_message("Errore nella creazione del file: " + nome_file, 'error')
                # ----------------------------------------------------
                # creo DF per ZPMR_CTRL_ASS
                # ----------------------------------------------------
                    # Pulisce i nomi delle colonne
                    df_ZPMR_CTRL_ASS = self.df_utils.clean_data(string_ZPMR_CTRL_ASS)
                    # Verifica che il DataFrame sia valido
                    if not(self.df_utils.check_dataframe(df_ZPMR_CTRL_ASS, name="ZPMR_CTRL_ASS")):
                        print("Errore nella verifica del DataFrame")
                        sys.exit(1)
                    else:
                        # Aggiunge la colonna per la verifica
                        df_ZPMR_CTRL_ASS = self.df_utils.add_concatenated_column_SAP(df_ZPMR_CTRL_ASS, "Valore Livello", "Valore Liv. Superiore", "Valore Liv. Superiore_1", "Liv.Sede")
                        # Stampa anteprima del dataframe
                        print("---- Stampa df: df_ZPMR_CTRL_ASS ----")                
                        print(df_ZPMR_CTRL_ASS)                
                        ## ------------Salvo il DF in un file---------------
                        nome_file = os.path.join(constants.A_ScriptDir, "df_ZPMR_CTRL_ASS") + ".csv"
                        result, error = self.df_utils.save_dataframe_to_csv(df_ZPMR_CTRL_ASS, 
                                                                            nome_file)
                        # Verifica del risultato
                        if result is True:
                            print(f"File {nome_file} salvato correttamente")
                            self.log_message("File " + nome_file + " creato correttamente!", 'success')
                        elif error is not None:
                            print(f"Si è verificato un errore nella creazione del file: " + nome_file + ": {error}")
                            self.log_message("Errore nella creazione del file: " + nome_file, 'error')
                # ----------------------------------------------------
                except Exception as e:
                    self.log_message(f"Creazione DF: Errore: {str(e)}", 'error')
                    return  
                # ------------fine creazione DF-----------------------

            
            # ----------------------------------------------------
            # verifica degli elementi della FL nelle tabelle
            # ----------------------------------------------------    
                
            # verifico la presenza degli elementi del primo livello nella tabella globale
            risultato_ZPMR_CONTROL_FL1_lev_1, error = self.df_utils.trova_differenze(self.df_FL, df_ZPMR_CONTROL_FL1_pivot, 'Livello_1', 'Livello_1')
            # Verifica del risultato
            if ((error is None) and (risultato_ZPMR_CONTROL_FL1_lev_1 is not None)):
                self.log_risultato_differenze("Livello_1", risultato_ZPMR_CONTROL_FL1_lev_1)
            elif (error is not None):
                print(f"Si è verificato un errore nella creazione della lista: risultato_ZPMR_CONTROL_FL1")
                self.log_message("Errore nella creazione della lista: risultato_ZPMR_CONTROL_FL1", 'error')
            
            # verifico la presenza degli elementi del secondo livello nella tabella globale
            risultato_ZPMR_CONTROL_FL1_lev_2, error = self.df_utils.trova_differenze(self.df_FL, df_ZPMR_CONTROL_FL1_pivot, 'Livello_2', 'Livello_2')
            # Verifica del risultato
            if ((error is None) and (risultato_ZPMR_CONTROL_FL1_lev_2 is not None)):
                self.log_risultato_differenze("Livello_2", risultato_ZPMR_CONTROL_FL1_lev_2)
            elif (error is not None):
                print(f"Si è verificato un errore nella creazione della lista: risultato_ZPMR_CONTROL_FL1_lev_2")
                self.log_message("Errore nella creazione della lista: risultato_ZPMR_CONTROL_FL1_lev_2", 'error')
            
            # verifico la presenza degli elementi del terzo livello nella tabella globale
            risultato_ZPMR_CONTROL_FL2_lev_3, error = self.df_utils.trova_differenze(self.df_FL, df_ZPMR_CONTROL_FL2_pivot, 'Livello_3', 'Livello_3')
            # Verifica del risultato
            if ((error is None) and (risultato_ZPMR_CONTROL_FL2_lev_3 is not None)):
                self.log_risultato_differenze("Livello_3", risultato_ZPMR_CONTROL_FL2_lev_3)
            elif (error is not None):
                print(f"Si è verificato un errore nella creazione della lista: risultato_ZPMR_CONTROL_FL2_lev_3")
                self.log_message("Errore nella creazione della lista: risultato_ZPMR_CONTROL_FL2_lev_3", 'error')

            # verifico la presenza degli elementi del quarto livello nella tabella globale
            risultato_ZPMR_CONTROL_FL2_lev_4, error = self.df_utils.trova_differenze(self.df_FL, df_ZPMR_CONTROL_FL2_pivot, 'Livello_4', 'Livello_4')
            # Verifica del risultato
            if ((error is None) and (risultato_ZPMR_CONTROL_FL2_lev_4 is not None)):
                self.log_risultato_differenze("Livello_4", risultato_ZPMR_CONTROL_FL2_lev_4)
            elif (error is not None):
                print(f"Si è verificato un errore nella creazione della lista: risultato_ZPMR_CONTROL_FL2_lev_4")
                self.log_message("Errore nella creazione della lista: risultato_ZPMR_CONTROL_FL2_lev_4", 'error')

            # verifico la presenza degli elementi del quinto livello nella tabella globale
            risultato_ZPMR_CONTROL_FL2_lev_5, error = self.df_utils.trova_differenze(self.df_FL, df_ZPMR_CONTROL_FL2_pivot, 'Livello_5', 'Livello_5')
            # Verifica del risultato
            if ((error is None) and (risultato_ZPMR_CONTROL_FL2_lev_5 is not None)):
                self.log_risultato_differenze("Livello_5", risultato_ZPMR_CONTROL_FL2_lev_5)
            elif (error is not None):
                print(f"Si è verificato un errore nella creazione della lista: risultato_ZPMR_CONTROL_FL2_lev_5")
                self.log_message("Errore nella creazione della lista: risultato_ZPMR_CONTROL_FL2_lev_5", 'error')

            # verifico la presenza degli elementi del sesto livello nella tabella globale
            risultato_ZPMR_CONTROL_FL2_lev_6, error = self.df_utils.trova_differenze(self.df_FL, df_ZPMR_CONTROL_FL2_pivot, 'Livello_6', 'Livello_6')
            # Verifica del risultato
            if ((error is None) and (risultato_ZPMR_CONTROL_FL2_lev_6 is not None)):
                self.log_risultato_differenze("Livello_6", risultato_ZPMR_CONTROL_FL2_lev_6)
            elif (error is not None):
                print(f"Si è verificato un errore nella creazione della lista: risultato_ZPMR_CONTROL_FL2_lev_6")
                self.log_message("Errore nella creazione della lista: risultato_ZPMR_CONTROL_FL2_lev_6", 'error')  

            # verifico la presenza degli elementi della tabella df_ZPMR_CTRL_ASS
            # NOTA BENE: La tabella CTRL_ASS contiene solo valori per fl di lunghezza > 3
            # prima di procedere filtro il df self.df_FL per considerare solo le fl con lunghezza maggiore di 3
            df_FL_lung_gt_3 = self.df_FL[self.df_FL['FL_Lunghezza'] > 3]
            if df_FL_lung_gt_3.empty:
                risultato_ZPMR_CTRL_ASS = None
                error = None
            else:
                risultato_ZPMR_CTRL_ASS, error = self.df_utils.trova_differenze(df_FL_lung_gt_3, df_ZPMR_CTRL_ASS, 'Check', 'Check')
                # Verifica del risultato
            if ((error is None) and (risultato_ZPMR_CTRL_ASS is not None)):
                self.log_risultato_differenze("risultato_ZPMR_CTRL_ASS", risultato_ZPMR_CTRL_ASS)
            elif (error is not None):
                print(f"Si è verificato un errore nella creazione della lista: risultato_ZPMR_CTRL_ASS")
                self.log_message("Errore nella creazione della lista: risultato_ZPMR_CTRL_ASS", 'error')              

            # verifico la presenza degli elementi della tabella df_ZPM4R_GL_T_FL
            # NOTA BENE: La tabella ZPM4R_GL_T_FL contiene solo valori per fl di lunghezza > 2
            # prima di procedere filtro il df self.df_FL per considerare solo le fl con lunghezza maggiore di 2
            df_FL_lung_gt_2 = self.df_FL[self.df_FL['FL_Lunghezza'] > 2]
            if df_FL_lung_gt_2.empty:
                risultato_ZPM4R_GL_T_FL = None
                error = None
            else:            
                risultato_ZPM4R_GL_T_FL, error = self.df_utils.trova_differenze(self.df_FL, df_ZPM4R_GL_T_FL, 'Check', 'Check')
            # Verifica del risultato
            if ((error is None) and (risultato_ZPM4R_GL_T_FL is not None)):
                self.log_risultato_differenze("risultato_ZPM4R_GL_T_FL", risultato_ZPM4R_GL_T_FL)
            elif (error is not None):
                print(f"Si è verificato un errore nella creazione della lista: risultato_ZPM4R_GL_T_FL")
                self.log_message("Errore nella creazione della lista: risultato_ZPM4R_GL_T_FL", 'error')

            # ----------------------------------------------------
            # creo i file per eseguire l'aggiornamento delle tabelle 
            # ----------------------------------------------------        

            # verifico che ci siano almeno una lista che contiene un elemento

            liste_ZPMR_CONTROL_FL2 = [
                risultato_ZPMR_CONTROL_FL1_lev_1,
                risultato_ZPMR_CONTROL_FL1_lev_2
            ]

            liste_ZPMR_CONTROL_FLn = [
                risultato_ZPMR_CONTROL_FL2_lev_3,
                risultato_ZPMR_CONTROL_FL2_lev_4,
                risultato_ZPMR_CONTROL_FL2_lev_5,
                risultato_ZPMR_CONTROL_FL2_lev_6
            ]

            # ------------verifico lista liste_ZPMR_CONTROL_FL2 prima di procedere -----------------------
            # Tratta None come lista vuota (lunghezza 0)
            if any(len(lista) > 0 if lista is not None else False for lista in liste_ZPMR_CONTROL_FL2):
                self.log_message("Creo file per aggiornamento tabelle ZPMR_CONTROL_FL2", 'info') # se esiste almeno una lista contenente elementi allora creo i file
                
                # ------------creo DF per ZPMR_CONTROL_FL2-----------------------
                df, error = self.df_utils.create_df_from_lists_ZPMR_CONTROL_FL2(constants.intestazione_ZPMR_FL_2,
                                                                        liste_ZPMR_CONTROL_FL2,
                                                                        tech_code,
                                                                        country_code)
                # Verifica del risultato
                if error is None:
                    print(f"Dataframe creato con successo!")
                    self.log_message("DF ZPMR_CONTROL_FL2 creato correttamente!", 'success')
                    self.FileGenerated["Total_files"] += 1
                    self.FileGenerated["ZPMR_CONTROL_FL2"]["generated"] = True
                    # ------------salvo il DF in un file csv-----------------------
                    result, error = self.df_utils.save_dataframe_to_csv(df, 
                                    constants.file_ZPMR_FL_2_UpLoad)
                    # Verifica del risultato
                    if result is True:
                        print(f"File {constants.file_ZPMR_FL_2_UpLoad} salvato correttamente")
                        self.log_message("File ZPMR_CONTROL_FL2 creato correttamente!", 'success')
                    elif error is not None:
                        print(f"Si è verificato un errore nella creazione del file: {error}")
                        self.log_message("Errore nella creazione del file ZPMR_CONTROL_FL2", 'error')
                else:
                    print(f"Si è verificato un errore nella creazione del DF: {error}")
                    self.log_message("Errore nella creazione del DF ZPMR_CONTROL_FL2", 'error')
                print(df)
            
            # ------------verifico lista liste_ZPMR_CONTROL_FLn prima di procedere -----------------------
            # Tratta None come lista vuota (lunghezza 0)
            if any(len(lista) > 0 if lista is not None else False for lista in liste_ZPMR_CONTROL_FLn):        
            #if any(len(lista) > 0 for lista in liste_ZPMR_CONTROL_FLn):
                self.log_message("Creo file per aggiornamento tabelle ZPMR_CONTROL_FL2", 'info') # se esiste almeno una lista contenente elementi allora creo i file
                # ------------creo DF per ZPMR_CONTROL_FLn-----------------------
                df, error = self.df_utils.create_df_from_lists_ZPMR_CONTROL_FLn(constants.intestazione_ZPMR_FL_n,
                                                                liste_ZPMR_CONTROL_FLn,
                                                                tech_code)
                # Verifica del risultato
                if error is None:
                    print(f"Dataframe creato con successo!")
                    self.log_message("DF ZPMR_CONTROL_FLn creato correttamente!", 'success')
                    self.FileGenerated["Total_files"] += 1
                    self.FileGenerated["ZPMR_CONTROL_FLn"]["generated"] = True
                    # ------------salvo il DF in un file csv-----------------------
                    result, error = self.df_utils.save_dataframe_to_csv(df, 
                                    constants.file_ZPMR_FL_n_UpLoad)
                    # Verifica del risultato
                    if result is True:
                        print(f"File {constants.file_ZPMR_FL_n_UpLoad} salvato correttamente")
                        self.log_message("File ZPMR_CONTROL_FLn creato correttamente!", 'success')
                    elif error is not None:
                        print(f"Si è verificato un errore nella creazione del file: {error}")
                        self.log_message("Errore nella creazione del file ZPMR_CONTROL_FLn", 'error')
                else:
                    print(f"Si è verificato un errore nella creazione del DF: {error}")
                    self.log_message("Errore nella creazione del DF ZPMR_CONTROL_FLn", 'error')
                print(df)   
            
            # ------------verifico lista risultato_ZPMR_CTRL_ASS prima di procedere -----------------------            
            # Verifico che la lista contenga elementi e che non sia None
            if len(risultato_ZPMR_CTRL_ASS) > 0 if risultato_ZPMR_CTRL_ASS is not None else False:
                # creo un df a partire dalla lista 
                df, error = self.re_utils.validate_and_create_df_from_CTRL_ASS_codes(risultato_ZPMR_CTRL_ASS, 
                                                                                    constants.intestazione_CTRL_ASS, 
                                                                                    self.df_regex, 
                                                                                    tech_code)
                # Verifica del risultato
                if error is None:
                    print(f"Dataframe creato con successo!")
                    self.log_message("DF ZPMR_CTRL_ASS creato correttamente!", 'success')
                    # ---------------------------------------------------------
                    # Ordino il risultato per evitare errori durante il caricamento in SAP
                    self.log_message("Ordino il DF ZPMR_CTRL_ASS in base alla lunghezza delle FL!", 'info')
                    result, df = self.df_utils.ordina_df_per_colonna(df, "FLLEVEL")
                    if result is False:
                        print(f"Errore nell'ordinamento del df ZPMR_CTRL_ASS")
                        self.log_message("Errore nell'ordinamento del df ZPMR_CTRL_ASS", 'error')
                        
                    # ------------salvo il DF in un file csv-----------------------
                    result, error = self.df_utils.save_dataframe_to_csv(df, 
                                    constants.file_ZPMR_CTRL_ASS_UpLoad)
                    # Verifica del risultato
                    if result is True:
                        print(f"File {constants.file_ZPMR_CTRL_ASS_UpLoad} salvato correttamente")
                        self.log_message("File upload ZPMR_CTRL_ASS creato correttamente!", 'success')
                        self.FileGenerated["Total_files"] += 1
                        self.FileGenerated["ZPMR_CTRL_ASS"]["generated"] = True
                    elif error is not None:
                        print(f"Si è verificato un errore nella creazione del file: {error}")
                        self.log_message("Errore nella creazione del file ZPMR_CTRL_ASS", 'error')
                else:
                    print(f"Si è verificato un errore nella creazione del DF: {error}")
                    self.log_message("Errore nella creazione del DF ZPMR_CTRL_ASS", 'error')
                print(df)             
            
            # ------------verifico lista risultato_ZPM4R_GL_T_FL prima di procedere -----------------------            
            # Verifico che la lista contenga elementi e che non sia None
            if len(risultato_ZPM4R_GL_T_FL) > 0 if risultato_ZPM4R_GL_T_FL is not None else False:
                # creo un df a partire dalla lista 
                df, error = self.re_utils.validate_and_create_df_from_ZPM4R_GL_T_FL_codes(risultato_ZPM4R_GL_T_FL, 
                                                                                    constants.intestazione_TECH_OBJ, 
                                                                                    self.df_regex, 
                                                                                    tech_code)
                
                # Verifica del risultato
                if error is None:
                    print(f"Dataframe creato con successo!")
                    self.log_message("DF ZPM4R_GL_T_FL creato correttamente!", 'success')
                    # ---------------------------------------------------------
                    # Ordino il risultato per evitare errori durante il caricamento in SAP
                    self.log_message("Ordino il DF ZPM4R_GL_T_FL in base alla lunghezza delle FL!", 'info')
                    result, df = self.df_utils.ordina_df_per_colonna(df, "FLLEVEL")
                    if result is False:
                        print(f"Errore nell'ordinamento del df ZPM4R_GL_T_FL")
                        self.log_message("Errore nell'ordinamento del df ZPM4R_GL_T_FL", 'error')

                    # ------------salvo il DF in un file csv-----------------------
                    result, error = self.df_utils.save_dataframe_to_csv(df, 
                                    constants.file_ZPMR_TECH_OBJ_UpLoad)
                    # Verifica del risultato
                    if result is True:
                        print(f"File {constants.file_ZPMR_CTRL_ASS_UpLoad} salvato correttamente")
                        self.log_message("File upload ZPM4R_GL_T_FL creato correttamente!", 'success')
                        self.FileGenerated["Total_files"] += 1
                        self.FileGenerated["ZPM4R_GL_T_FL"]["generated"] = True
                    elif error is not None:
                        print(f"Si è verificato un errore nella creazione del file: {error}")
                        self.log_message("Errore nella creazione del file ZPM4R_GL_T_FL", 'error')
                else:
                    print(f"Si è verificato un errore nella creazione del DF: {error}")
                    self.log_message("Errore nella creazione del DF ZPM4R_GL_T_FL", 'error')
                print(df)
            
            # ------------Verifico creazione file per abilitare tasto UpLoad----------------------- 
            if (self.FileGenerated["Total_files"]>0):
                self.upload_button.setEnabled(True)
            else:
                print(f"Le tabelle SAP risultano aggiornate")
                self.log_message("Le tabelle SAP risultano aggiornate", 'success')            
                self.upload_button.setEnabled(False)

        # ----------------------------------------------------
        # Verifica completata - ripristino il tasto di estrazione dei dati
        # ----------------------------------------------------
        self.extract_button.setEnabled(True)
        # Abilita il tasto Sedi Tecniche solo se i dati provengono da Excel e ci sono FL validate
        if not self.df_FL.empty and self.data_from_excel:
            self.create_st_button.setEnabled(True)

    # Chiave unica condivisa da tutte le finestre di apertura/salvataggio file:
    # l'ultima cartella usata in un dialog viene riproposta anche negli altri
    LAST_DIR_KEY = "last_dir/file_dialog"

    def _get_last_dir(self, default_dir: str) -> str:
        """Restituisce l'ultima cartella usata in una qualsiasi finestra di apertura/salvataggio.
        Alla prima apertura, o se la cartella memorizzata non esiste più, restituisce default_dir."""
        last_dir = self.settings.value(self.LAST_DIR_KEY, "", type=str)
        if last_dir and os.path.isdir(last_dir):
            return last_dir
        return default_dir

    def _set_last_dir(self, file_path: str) -> None:
        """Memorizza la cartella del file selezionato per riproporla alla successiva apertura di un dialog."""
        self.settings.setValue(self.LAST_DIR_KEY, os.path.dirname(file_path))

    def open_excel_file(self):
        """Apre un file Excel (.xls/.xlsx) e carica il contenuto della colonna 'FL' nella text area"""
        file_path, _ = QFileDialog.getOpenFileName(
            self,
            "Apri file Excel",
            self._get_last_dir(self.current_dir),
            "File Excel (*.xlsx *.xls)"
        )
        if not file_path:
            return
        self._set_last_dir(file_path)

        try:
            # Legge il file Excel
            if file_path.lower().endswith('.xls'):
                self.df_excel = pd.read_excel(file_path, engine='xlrd')
            else:
                self.df_excel = pd.read_excel(file_path, engine='openpyxl')

            # Fix encoding: corregge caratteri UTF-8 letti erroneamente come Latin-1
            # e rimuove spazi superflui iniziali/finali (es. FL incollate con spazi)
            def fix_encoding(val):
                if not isinstance(val, str):
                    return val
                try:
                    val = val.encode('latin-1').decode('utf-8')
                except (UnicodeEncodeError, UnicodeDecodeError):
                    pass
                return val.strip()

            for col in self.df_excel.select_dtypes(include=['object']).columns:
                self.df_excel[col] = self.df_excel[col].apply(fix_encoding)

            # Normalizza le intestazioni: accetta anche i nomi italiani
            # ('Sede tecnica' -> 'FL', 'Descrizione' -> 'Descriptions'),
            # ignorando maiuscole/minuscole e spazi superflui
            column_aliases = {
                'FL': ['fl', 'sede tecnica'],
                'Descriptions': ['descriptions', 'descrizione'],
            }
            rename_map = {}
            for canonical, aliases in column_aliases.items():
                matches = [c for c in self.df_excel.columns
                           if isinstance(c, str) and ' '.join(c.split()).lower() in aliases]
                if len(matches) > 1:
                    self.log_message(f"Il file Excel contiene più colonne equivalenti a '{canonical}': {matches}", 'error')
                    QMessageBox.warning(self, "Errore",
                                        f"Il file Excel contiene più colonne equivalenti a '{canonical}': {', '.join(matches)}.\n"
                                        "Mantenere una sola colonna.")
                    return
                if matches and matches[0] != canonical:
                    rename_map[matches[0]] = canonical
            if rename_map:
                self.df_excel = self.df_excel.rename(columns=rename_map)
                self.log_message(f"Colonne rinominate: {rename_map}", 'info')

            # Verifica che la colonna 'FL' esista
            if 'FL' not in self.df_excel.columns:
                self.log_message("Il file Excel non contiene la colonna 'FL' o 'Sede tecnica'", 'error')
                QMessageBox.warning(self, "Errore", "Il file Excel selezionato non contiene la colonna 'FL' o 'Sede tecnica'.")
                return
            
            ## Ordino i dati in base alla struttura gerarchica per consentire il corretto caricamento in SAP
            # --- LOGICA DI ORDINAMENTO ---
            
            # 1. Verifichiamo la presenza di dati
            if not self.df_excel['FL'].notna().any():
                self.log_message("La colonna 'FL' nel file Excel è vuota", 'warning')
                return
            # Se sono presenti dati allora procediamo
            self.log_message("Ordinamento dei dati in base alla gerarchia FL...", 'info')
            
            # 2. Creiamo la chiave temporanea (tupla di segmenti)
            # Usiamo la tupla perché Pandas la confronta elemento per elemento:
            # ['A'] < ['A', 'B'] -> Rispetta la gerarchia Padre-Figlio
            self.df_excel['temp_sort'] = self.df_excel['FL'].str.split('-').apply(tuple)
            
            # 3. Ordiniamo in modo stabile
            # 'kind=stable' mantiene l'ordine originale tra i "fratelli"
            self.df_excel = self.df_excel.sort_values(by='temp_sort', kind='stable')

            # 4. Rimuoviamo la colonna di supporto
            self.df_excel = self.df_excel.drop(columns='temp_sort')

            # 5. Opzionale: Reset dell'indice
            self.df_excel = self.df_excel.reset_index(drop=True)            


            # Estrae i valori della colonna FL e li carica nella text area
            fl_values = self.df_excel['FL'].dropna().astype(str).tolist()
            if not fl_values:
                self.log_message("La colonna 'FL' nel file Excel è vuota", 'warning')
                return

            # Inserisce i dati nella text area (una FL per riga)
            self.clipboard_area.setPlainText("\n".join(fl_values))
            self.data_from_excel = True
            self.log_message(f"Caricate {len(fl_values)} FL dal file Excel", 'success')

        except ImportError as e:
            self.log_message(f"Libreria mancante per leggere il file: {str(e)}", 'error')
            QMessageBox.warning(self, "Errore", f"Libreria mancante: {str(e)}\nInstallare con: pip install xlrd")
        except Exception as e:
            self.log_message(f"Errore nell'apertura del file Excel: {str(e)}", 'error')
            QMessageBox.warning(self, "Errore", f"Impossibile leggere il file Excel:\n{str(e)}")

    def _ricava_campo(self, df_st: pd.DataFrame, campo: str) -> Tuple[bool, Optional[pd.Series]]:
        """
        Ricava il valore di un campo specifico per ogni sede tecnica in df_st['TPLNR']
        effettuando il matching con le espressioni regolari in self.df_regex.

        Per ogni FL:
          - calcola la lunghezza (numero di '-' + 1)
          - filtra df_regex per FL_Lunghezza corrispondente
          - verifica le regex del sottoinsieme: deve matchare esattamente 1
          - se 0 o >1 match → aggiunge alla lista degli errori

        Returns:
            (True, pd.Series con i valori del campo) se tutte le FL hanno un match univoco
            (False, None) se ci sono errori, dopo aver mostrato il messaggio all'utente
        """
        if self.df_regex.empty:
            self.log_message(f"Impossibile ricavare {campo}: df_regex non disponibile", 'error')
            QMessageBox.warning(self, "Errore", f"Le espressioni regolari per il campo '{campo}' non sono disponibili.\nEseguire prima la verifica dei dati.")
            return False, None

        rbnr_values = []
        errori = []

        if campo == 'RBNR':
            intestazione_campo = "Catalog Profile"
        elif campo == 'EQART':
            intestazione_campo = "Tech.Obj.SAP CODE"

        for tplnr in df_st['TPLNR']:
            lunghezza = tplnr.count('-') + 1
            subset = self.df_regex[self.df_regex['FL_Lunghezza'] == lunghezza]

            match_rows = []
            for _, row in subset.iterrows():
                if re.fullmatch(row['FL_RE'], tplnr):
                    match_rows.append(row)

            if len(match_rows) == 0:
                errori.append(f"  • {tplnr}  → nessuna regex corrispondente (lunghezza {lunghezza})")
                rbnr_values.append(None)
            elif len(match_rows) > 1:
                regex_list = ', '.join(r['FL_RE'] for r in match_rows)
                errori.append(f"  • {tplnr}  → {len(match_rows)} regex corrispondenti: {regex_list}")
                rbnr_values.append(None)
            else:
                rbnr_values.append(match_rows[0][intestazione_campo])

        if errori:
            msg = f"Impossibile ricavare {campo} per le seguenti sedi tecniche:\n\n" + "\n".join(errori)
            self.log_message(f"Errore {campo}: {len(errori)} sedi tecniche non risolte", 'error')
            QMessageBox.warning(self, f"Errore - {campo} non determinabile", msg)
            return False, None

        return True, pd.Series(rbnr_values, index=df_st.index)

    def create_sedi_tecniche_file(self):
        """Crea un file TSV per l'upload delle sedi tecniche in SAP a partire dalle FL validate"""
        if self.df_FL.empty:
            self.log_message("Nessuna FL validata disponibile per creare il file sedi tecniche", 'warning')
            return

        try:
            # Intestazione completa per il file sedi tecniche
            header_cols = [
                "TPLNR", "PLTXT", "TPLKZ", "FLTYP", "EQART", "BRGEW", "GEWEI", "GROES",
                "INVNR", "DATAB", "ANSWT", "WAERS", "ANSDT", "HERST", "HERLD", "TYPBZ",
                "BAUJJ", "BAUMM", "MAPAR", "SERGE", "SWERK", "STORT", "BEBER", "MSGRP",
                "ABCKZ", "EQFNR", "BUKRS", "KOSTL", "RBNR", "ANLNR", "ANLUN", "PROID",
                "IWERK", "INGRP", "GEWRK", "WERGW", "TPLMA", "POSNR", "SUBMT", "IEQUI",
                "EINZL", "NAME1", "SORT1", "STREET", "HOUSE_NUM1", "POST_CODE1", "CITY1",
                "COUNTRY", "REGION", "TIME_ZONE", "TEL_NUMBER", "MOB_NUMBER", "FAX_NUMBER",
                "SMTP_ADDR", "PARVW", "PARNR", "TEL_NUMBER_OLD", "MOB_NUMBER_OLD",
                "FAX_NUMBER_OLD", "ZZITO_CAP_NOM", "ZZITO_CAP_PART", "PARNR_OLD",
                "SMTP_ADDR_OLD", "PARVW_OLD", "LONGITUDE", "LATITUDE", "ALTITUDE",
                "Z_ABCKZ", "TRPNR", "ADRNRI"
            ]

            # Crea il DataFrame con la struttura richiesta
            df_st = pd.DataFrame(columns=header_cols)

            # Popola la colonna TPLNR con le FL validate
            # Verifichiamo l'esistenza in modo esplicito
            if 'FL' in self.df_excel.columns:
                df_st['TPLNR']  = self.df_excel['FL'].str.upper()
            else:
                raise ValueError("Colonna 'FL' non trovata nel DataFrame.")

            # ----------------------------------------------------
            # Verifico che tutte le sedi tecniche abbiano lo stesso primo e secondo livello
            # (stesso controllo eseguito in extract_data, a partire dalla riga 889, per garantire
            # che le sedi tecniche in elenco siano omogenee prima di proseguire)
            # ----------------------------------------------------
            tplnr_split = df_st['TPLNR'].str.split('-', expand=True)

            unique_values_lev1 = tplnr_split[0].nunique()
            if unique_values_lev1 > 1:
                different_values_lev1 = tplnr_split[0].unique()
                different_values_str_lev1 = "\n".join([str(val) for val in different_values_lev1])
                msg = f"Trovati {unique_values_lev1} valori diversi nel primo livello delle sedi tecniche.\nValori diversi:\n{different_values_str_lev1}"
                self.log_message(f"Errore: {msg}", 'error')
                QMessageBox.warning(self, "Errore", msg)
                return

            if tplnr_split.shape[1] > 1:
                livello_2 = tplnr_split[1].dropna()
                unique_values_lev2 = livello_2.nunique()
                if unique_values_lev2 > 1:
                    different_values_lev2 = livello_2.unique()
                    different_values_str_lev2 = "\n".join([str(val) for val in different_values_lev2])
                    msg = f"Trovati {unique_values_lev2} valori diversi nel secondo livello delle sedi tecniche.\nValori diversi:\n{different_values_str_lev2}"
                    self.log_message(f"Errore: {msg}", 'error')
                    QMessageBox.warning(self, "Errore", msg)
                    return

            self.log_message("Check: Tutti i valori di primo e secondo livello delle sedi tecniche sono uguali", 'success')

            # Popola la colonna PLTXT con le Descriptions
            if 'Descriptions' in self.df_excel.columns:
                df_st['PLTXT']  = self.df_excel['Descriptions']
            else:
                raise ValueError("Colonna 'Descriptions' non trovata nel DataFrame.")
            
            # Ricavo il codice della tecnologia
            try:
                unique_values = df_st['TPLNR'].str[2:3].unique()
                # 2. Se c'è esattamente un solo valore distinto, lo assegni
                if len(unique_values) == 1:
                    technology = unique_values[0]
                else:
                    # Gestione caso con più valori diversi (es. alcune 'E', alcune 'A')
                    raise ValueError("Valore non valido per il codice tecnologia - Valori multipli.")
     
                # Verifico se il codice tecnologia è contenuto nella tabella PlantSection.csv e ricavo il corrispondente PlantSectionCode
                file_PlantSection = constants.file_PlantSection
                PlantSectionCode = self.file_utils.trova_valore(file_PlantSection, 
                            valore_da_cercare=technology, 
                            colonna_da_cercare="Code", 
                            colonna_da_restituire="PlantSectionCode")
                
                if PlantSectionCode is None:
                    raise ValueError("Valore non presente in tabella PlantSection.csv.")
                else:
                    df_st['FLTYP'] = technology.upper()

            except Exception:
                raise ValueError("Valore non valido per il codice tecnologia.")
            
            # Attribuisco il valore Plant section
            try:
                df_st['BEBER'] = str(PlantSectionCode)
            except Exception:
                raise ValueError("Errore nell'attribuzione del codice Plant Section.")

            # Ricavo codice country
            try:
                df_st['COUNTRY'] = df_st['TPLNR'].str[0:2].str.upper()
            except Exception:
                raise ValueError("Valore non valido per il codice country.")
            
            # Ricavo il codice struttura
            try:
                # 1. Calcoliamo la base: "Z-R" + il terzo carattere (indice 2)
                base_string = "Z-R" + df_st['TPLNR'].str[2:3]

                # 2. Contiamo le occorrenze del carattere "-" per ogni riga
                dash_count = df_st['TPLNR'].str.count("-")

                # 3. Definiamo il suffisso ("M" se <= 1, "S" se > 1)
                # Usiamo np.where per una logica condizionale veloce su intere colonne
                suffix = np.where(dash_count <= 1, "M", "S")

                # 4. Uniamo tutto nella nuova colonna
                df_st['TPLKZ'] = base_string + suffix

                # 5. Eccezione Hydro: la struttura per i livelli > 2 è Z-RLS (non Z-RHS),
                #    coerente con la logica usata per le tabelle di controllo
                df_st.loc[df_st['TPLKZ'].str.upper() == "Z-RHS", 'TPLKZ'] = "Z-RLS"

            except Exception:
                raise ValueError("Valore non valido per il codice struttura.")

            # Ricavo il codice parent
            # Per ricavare il codice parent, rimuoviamo l'ultimo segmento dopo l'ultimo "-" se esiste
            try:
                df_st['TPLMA'] = df_st['TPLNR'].apply(lambda x: x.rsplit('-', 1)[0] if '-' in x else '')
            except Exception:
                raise ValueError("Valore non valido per il codice parent.")

            # Apre il dialog per la raccolta dei dati comuni delle sedi tecniche
            # (il campo STORT viene adattato in base alla country delle FL)
            country_code = df_st['COUNTRY'].iloc[0] if not df_st['COUNTRY'].empty else None
            dialog = SediTecnicheDataDialog(self, country_code=country_code)
            if dialog.exec_() != QDialog.Accepted:
                self.log_message("Creazione file sedi tecniche annullata dall'utente", 'warning')
                return

            # Popola le colonne del DataFrame con i valori inseriti dall'utente
            user_values = dialog.get_values()
            for col_name, value in user_values.items():
                df_st[col_name] = value

            # Ricava RBNR (Catalog Profile) tramite matching con le espressioni regolari
            success, rbnr_series = self._ricava_campo(df_st, campo='RBNR')
            if not success:
                return
            df_st['RBNR'] = rbnr_series

            # Ricava EQART (Equipment Type) tramite matching con le espressioni regolari
            success, eqart_series = self._ricava_campo(df_st, campo='EQART')
            if not success:
                return
            df_st['EQART'] = eqart_series

            # Chiede all'utente dove salvare il file
            file_path, _ = QFileDialog.getSaveFileName(
                self,
                "Salva file Sedi Tecniche",
                os.path.join(self._get_last_dir(constants.path_file_UpLoad),
                             "Sedi_Tecniche_UpLoad.txt"),
                "File TSV (*.txt);;File CSV (*.csv)"
            )
            if not file_path:
                return
            self._set_last_dir(file_path)

            # Salva il file TSV con separatore ;
            df_st.to_csv(file_path, index=False, sep='\t', encoding='utf-8-sig')

            self.log_message(f"File sedi tecniche creato: {os.path.basename(file_path)} ({len(df_st)} righe)", 'success')

        except Exception as e:
            self.log_message(f"Errore nella creazione del file sedi tecniche: {str(e)}", 'error')
            QMessageBox.warning(self, "Errore", f"Impossibile creare il file:\n{str(e)}")
            return

    def config_button(self):
        self.config_window = ConfigWindow(self)
        self.config_window.show()

    def config(self):
        """Apre la finestra di configurazione"""
        self.config_window = ConfigWindow(self)
        if self.config_window.exec_() == QDialog.Accepted:
            # Ricarica la configurazione dopo che è stata salvata
            self.validation_config = load_config_from_file()
            self.log_message("Configurazione aggiornata", 'success')

    def upload_data(self):
        # ------------Verifico che ci siano file da caricare----------------------- 
        if (self.FileGenerated["Total_files"] == 0):
            # Crea la finestra di dialogo con messaggio
            msg_box_info = QMessageBox()
            msg_box_info.setWindowTitle("Attenzione")  # Titolo della finestra
            msg_box_info.setText("Non ci sono file da caricare.")  # Testo del messaggio
            msg_box_info.setIcon(QMessageBox.Warning)  # Icona informativa
            msg_box_info.setStandardButtons(QMessageBox.Ok)  # Solo pulsante OK

            # Mostra la finestra e attendi che l'utente prema OK
            msg_box_info.exec_()
            self.upload_button.setEnabled(False)
            return
        else:
        # ----------------------------------------------------
        # Carico i file in SAP 
        # ---------------------------------------------------- 
            # ------------Creo una finestra di dialogo (yes/no) per richiedere conferma al caricamento dei file----------------------- 
            # Crea la finestra di dialogo
            msg_box_YesNo = QMessageBox()
            msg_box_YesNo.setWindowTitle("Aggiornamento Tabelle SAP")
            msg_box_YesNo.setText("Caricare i file di aggiornamento delle tabelle global SAP?")
            msg_box_YesNo.setIcon(QMessageBox.Question)

            # Imposta i pulsanti
            msg_box_YesNo.setStandardButtons(QMessageBox.Yes | QMessageBox.No)
            msg_box_YesNo.setDefaultButton(QMessageBox.No)  # Default è No per evitare click accidentali

            # Personalizza il testo dei pulsanti (opzionale)
            msg_box_YesNo.button(QMessageBox.Yes).setText("Sì")
            msg_box_YesNo.button(QMessageBox.No).setText("No")

            # Mostra la finestra di dialogo e ottieni la risposta
            response = msg_box_YesNo.exec_()

            # Verifica la risposta e procedi di conseguenza
            if (response == QMessageBox.Yes):
                # Codice per caricare i file di aggiornamento
                self.log_message("Avvio caricamento degli aggiornamenti...", 'info')
                print("Avvio caricamento degli aggiornamenti...")
                try:
                    with SAP_Connection.SAPGuiConnection() as sap:
                        if sap.is_connected():
                            session = sap.get_session()
                            if session:
                                self.log_message("Connessione SAP attiva", 'success')
                                loader = SAP_Transactions.SAPDataUpLoader(session)
                                # Itera su tutte le chiavi del dizionario
                                for key, value in self.FileGenerated.items():
                                    # Verifica se la chiave inizia con "ZPM" e che si riferisca ad un file generato
                                    if isinstance(key, str) and key.startswith("ZPM") and value["generated"]:
                                        # Verifica quale routine specifica chiamare in base al nome
                                        if key == "ZPMR_CONTROL_FL2":
                                            result = loader.UpLoadLivello_2_SAP(value["path"])
                                            # Verifica del risultato
                                            if result is True:
                                                print(f"Tabella ZPMR_CONTROL_FL2 aggiornata correttamente!")
                                                self.log_message("Tabella ZPMR_CONTROL_FL2 aggiornata correttamente!", 'success')
                                            else:
                                                print(f"Si è verificato un errore nel caricamento del file:\n\t {value["path"]}")
                                                self.log_message("Errore nel caricamento del file: ZPMR_CONTROL_FL2", 'error')
                                        elif key == "ZPMR_CONTROL_FLn":
                                            result = loader.UpLoadLivello_n_SAP(value["path"])
                                            # Verifica del risultato
                                            if result is True:
                                                print(f"Tabella ZPMR_CONTROL_FLn aggiornata correttamente!")
                                                self.log_message("Tabella ZPMR_CONTROL_FLn aggiornata correttamente!", 'success')
                                            else:
                                                print(f"Si è verificato un errore nel caricamento del file:\n\t {value["path"]}")
                                                self.log_message("Errore nel caricamento del file: ZPMR_CONTROL_FLn", 'error')
                                        elif key == "ZPMR_CTRL_ASS":
                                            result = loader.UpLoadCTRL_ASS(value["path"])
                                            # Verifica del risultato
                                            if result is True:
                                                print(f"Tabella ZPMR_CTRL_ASS aggiornata correttamente!")
                                                self.log_message("Tabella ZPMR_CTRL_ASS aggiornata correttamente!", 'success')
                                            else:
                                                print(f"Si è verificato un errore nel caricamento del file:\n\t {value["path"]}")
                                                self.log_message("Errore nel caricamento del file: ZPMR_CTRL_ASS", 'error')                                        
                                        elif key == "ZPM4R_GL_T_FL":
                                            result = loader.UpLoadTECH_OBJ(value["path"])
                                            # Verifica del risultato
                                            if result is True:
                                                print(f"Tabella ZPM4R_GL_T_FL aggiornata correttamente!")
                                                self.log_message("Tabella ZPM4R_GL_T_FL aggiornata correttamente!", 'success')
                                            else:
                                                print(f"Si è verificato un errore nel caricamento del file:\n\t {value["path"]}")
                                                self.log_message("Errore nel caricamento del file: ZPM4R_GL_T_FL", 'error')                                                  
                                        else:
                                            pass  
                                print("Aggiornamento terminato.")
                                self.log_message("Aggiornamento tabelle SAP terminato.", 'info')                                                                           
                        else:
                            self.log_message("Connessione SAP NON attiva", 'error')
                            return
                except Exception as e:
                    self.log_message(f"Caricamento aggiornamenti SAP: Errore: {str(e)}", 'error')
                    return             
            else:
                # Codice da eseguire se l'utente ha selezionato "No"
                self.log_message("Aggiornamento annullato dall'utente.", 'warning')
                print("Aggiornamento annullato dall'utente.")
                return

# Classe per la raccolta dati sedi tecniche
class RilevaDatiDialog(QDialog):
    """Dialog per l'inserimento della sede tecnica da cui rilevare i valori dei campi in SAP."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Rileva dati da sede tecnica")
        self.resize(420, 160)

        layout = QVBoxLayout(self)

        label = QLabel("Rileva i valori da sede tecnica esistente (inserire almeno 2 livelli):")
        label.setWordWrap(True)
        label.setStyleSheet("font-weight: bold; font-size: 13px; margin-bottom: 8px;")
        layout.addWidget(label)

        self.tplnr_edit = QLineEdit()
        self.tplnr_edit.setPlaceholderText("Es. ESH-BCNA")
        self.tplnr_edit.textChanged.connect(self._update_ok_button)
        layout.addWidget(self.tplnr_edit)

        layout.addStretch()

        # Pulsanti OK e Annulla
        button_layout = QHBoxLayout()
        self.ok_button = QPushButton("OK")
        self.ok_button.setEnabled(False)
        self.ok_button.clicked.connect(self.accept)
        self.ok_button.setStyleSheet("""
            QPushButton {
                background-color: #4CAF50; color: white;
                font-weight: bold; padding: 8px; border-radius: 4px;
            }
            QPushButton:hover { background-color: #45a049; }
            QPushButton:disabled { background-color: #cccccc; color: #666666; }
        """)

        self.cancel_button = QPushButton("Annulla")
        self.cancel_button.clicked.connect(self.reject)
        self.cancel_button.setStyleSheet("""
            QPushButton {
                background-color: #f44336; color: white;
                font-weight: bold; padding: 8px; border-radius: 4px;
            }
            QPushButton:hover { background-color: #da190b; }
        """)

        button_layout.addStretch()
        button_layout.addWidget(self.ok_button)
        button_layout.addWidget(self.cancel_button)
        layout.addLayout(button_layout)

    def _update_ok_button(self):
        """Abilita il tasto OK solo se la sede tecnica inserita contiene almeno 2 livelli."""
        levelli = [lvl for lvl in self.tplnr_edit.text().strip().split("-") if lvl]
        self.ok_button.setEnabled(len(levelli) >= 2)

    def get_tplnr(self) -> str:
        """Restituisce il codice della sede tecnica inserita."""
        return self.tplnr_edit.text().strip().upper()


class SediTecnicheDataDialog(QDialog):
    """Dialog per la raccolta dei dati comuni delle sedi tecniche per l'upload in SAP."""

    # Definizione dei campi: (nome_colonna, etichetta, placeholder, regex_pattern, max_length, optional)
    BASE_FIELD_DEFINITIONS = [
        ("SWERK",     "Maintenance plant",       "ITEY",               r"^[A-Za-z0-9]{4}$",    4,  False),
        ("STORT",     "Location",                "00",                 r"^\d{2}$",              2,  False),
        ("ABCKZ",     "Property",                "P",                  r"^[PIpi]$",             1,  False),
        ("BUKRS",     "Company code",            "IT0H",               r"^[A-Za-z0-9]{4}$",    4,  False),
        ("KOSTL",     "Cost center",             "IT0HBS0007",         r"^[A-Za-z0-9]{10}$",  10,  False),
        ("IWERK",     "Planning plant",          "ITEY",               r"^[A-Za-z0-9]{4}$",    4,  False),
        ("INGRP",     "Planning group",          "IE0",                r"^[A-Za-z0-9]{3}$",    3,  False),
        ("GEWRK",     "Main work center",        "I_MAINT",            r"^[A-Za-z0-9_]{2,8}$", 8,  False), # maggiore di 2 e minore di 8
        ("WERGW",     "Plant work center",       "ITEY",               r"^[A-Za-z0-9]{4}$",    4,  False),
        ("LONGITUDE", "Geolocation longitude",   "-74,80993571",       r"^-?\d+,\d+$",        20,  True),
        ("LATITUDE",  "Geolocation latitude",    "10,571545650408375", r"^-?\d+,\d+$",        25,  True),
    ]

    # Definizione del campo STORT alternativa per le FL con Country = ES
    # STORT_DEFINITION_ES = ("STORT", "Location", "CH BARCENA", r"^[A-Za-z0-9 -_]{10}$", 10, False)
    STORT_DEFINITION_ES = ("STORT","Location","00",r"^\d{2}$",2,False)

    def __init__(self, parent=None, country_code: str = None):
        super().__init__(parent)
        self.setWindowTitle("Dati Sedi Tecniche")
        self.resize(500, 500)

        # Costruisce la definizione dei campi, adattando STORT in base alla country delle FL
        self.FIELD_DEFINITIONS = [
            self.STORT_DEFINITION_ES if (country_code == "ES" and col_name == "STORT") else
            (col_name, label, placeholder, pattern, max_len, optional)
            for col_name, label, placeholder, pattern, max_len, optional in self.BASE_FIELD_DEFINITIONS
        ]

        layout = QVBoxLayout(self)

        # Intestazione
        header = QLabel("Inserisci i dati comuni per le sedi tecniche:")
        header.setStyleSheet("font-weight: bold; font-size: 13px; margin-bottom: 8px;")
        layout.addWidget(header)

        # Form con i campi
        form_layout = QFormLayout()
        form_layout.setLabelAlignment(Qt.AlignRight)
        self.fields = {}

        for col_name, label, placeholder, pattern, max_len, optional in self.FIELD_DEFINITIONS:
            line_edit = QLineEdit()
            line_edit.setPlaceholderText(placeholder)
            line_edit.setMaxLength(max_len)
            # Validator basato su regex
            validator = QRegExpValidator(QRegExp(pattern))
            line_edit.setValidator(validator)
            # Connette il segnale per aggiornare lo stato del tasto OK
            line_edit.textChanged.connect(self._update_ok_button)
            prefix = "" if optional else "* "
            form_layout.addRow(f"{prefix}{label} ({col_name}):", line_edit)
            self.fields[col_name] = line_edit

        layout.addLayout(form_layout)

        # Pulsante per rilevare i valori dei campi da una sede tecnica esistente in SAP
        self.rileva_dati_button = QPushButton("Rileva dati")
        self.rileva_dati_button.clicked.connect(self._rileva_dati)
        self.rileva_dati_button.setStyleSheet("""
            QPushButton {
                background-color: #2196F3; color: white;
                font-weight: bold; padding: 8px; border-radius: 4px;
            }
            QPushButton:hover { background-color: #1976D2; }
        """)
        layout.addWidget(self.rileva_dati_button)

        # Etichetta con l'elenco dei campi che non rispettano le regole
        self.error_label = QLabel()
        self.error_label.setWordWrap(True)
        self.error_label.setStyleSheet("color: #d32f2f;")
        layout.addWidget(self.error_label)

        layout.addStretch()

        # Pulsanti OK e Annulla
        button_layout = QHBoxLayout()
        self.ok_button = QPushButton("OK")
        self.ok_button.setEnabled(False)
        self.ok_button.clicked.connect(self.accept)
        self.ok_button.setStyleSheet("""
            QPushButton {
                background-color: #4CAF50; color: white;
                font-weight: bold; padding: 8px; border-radius: 4px;
            }
            QPushButton:hover { background-color: #45a049; }
            QPushButton:disabled { background-color: #cccccc; color: #666666; }
        """)

        self.cancel_button = QPushButton("Annulla")
        self.cancel_button.clicked.connect(self.reject)
        self.cancel_button.setStyleSheet("""
            QPushButton {
                background-color: #f44336; color: white;
                font-weight: bold; padding: 8px; border-radius: 4px;
            }
            QPushButton:hover { background-color: #da190b; }
        """)

        button_layout.addStretch()
        button_layout.addWidget(self.ok_button)
        button_layout.addWidget(self.cancel_button)
        layout.addLayout(button_layout)

        self._update_ok_button()

    @staticmethod
    def _check_value(value: str, placeholder: str, pattern: str, max_len: int, optional: bool) -> Optional[str]:
        """Verifica un valore rispetto alle regole del campo.
        Restituisce None se il valore è valido, altrimenti la descrizione dell'errore."""
        if not value:
            return None if optional else "campo obbligatorio non compilato"
        if len(value) > max_len:
            return f"lunghezza {len(value)} superiore al massimo consentito ({max_len})"
        if not re.fullmatch(pattern, value):
            return f"formato non valido (es. '{placeholder}', regola: {pattern})"
        return None

    def _update_ok_button(self):
        """Abilita il tasto OK solo se tutti i campi obbligatori sono validi e non vuoti.
        I campi opzionali vengono validati solo se compilati.
        I campi compilati che non rispettano le regole vengono evidenziati in rosso e
        elencati, con il motivo dell'errore, sotto il form."""
        invalid_fields = []
        missing_fields = []
        for col_name, label, placeholder, pattern, max_len, optional in self.FIELD_DEFINITIONS:
            line_edit = self.fields[col_name]
            text = line_edit.text().strip()
            error = self._check_value(text, placeholder, pattern, max_len, optional)
            if error and text:
                invalid_fields.append(f"{label} ({col_name}): {error}")
                line_edit.setStyleSheet("border: 2px solid #d32f2f;")
                line_edit.setToolTip(error)
            else:
                if error:
                    missing_fields.append(col_name)
                line_edit.setStyleSheet("")
                line_edit.setToolTip("")

        messages = []
        if invalid_fields:
            messages.append("Campi non conformi alle regole:\n- " + "\n- ".join(invalid_fields))
        if missing_fields:
            messages.append("Campi obbligatori non compilati: " + ", ".join(missing_fields))
        self.error_label.setText("\n".join(messages))

        self.ok_button.setEnabled(not invalid_fields and not missing_fields)

    def get_values(self) -> dict:
        """Restituisce un dizionario {nome_colonna: valore} con i dati inseriti."""
        return {col: edit.text().strip().upper() for col, edit in self.fields.items()}

    def _rileva_dati(self):
        """Apre la finestra per l'inserimento della sede tecnica e popola i campi con i valori
        letti da SAP tramite lo script SAP_Find_Field_Value.rileva_dati_sede_tecnica."""
        dialog = RilevaDatiDialog(self)
        if dialog.exec_() != QDialog.Accepted:
            return

        tplnr = dialog.get_tplnr()

        try:
            with SAP_Connection.SAPGuiConnection() as sap:
                if not sap.is_connected():
                    QMessageBox.warning(self, "Errore", "Connessione SAP NON attiva.")
                    return
                session = sap.get_session()
                valori = SAP_Find_Field_Value.rileva_dati_sede_tecnica(session, tplnr)
        except Exception as e:
            QMessageBox.warning(self, "Errore", f"Errore durante la lettura dei dati da SAP:\n{str(e)}")
            return

        if not valori:
            QMessageBox.warning(self, "Errore", f"Impossibile rilevare i dati dalla sede tecnica '{tplnr}'.")
            return

        # Verifica i valori letti da SAP prima di inserirli nei campi: setText() troncherebbe
        # silenziosamente i valori più lunghi di max_length, nascondendo l'errore
        errori = []
        for col_name, label, placeholder, pattern, max_len, optional in self.FIELD_DEFINITIONS:
            valore = valori.get(col_name, "")
            error = self._check_value(valore, placeholder, pattern, max_len, optional)
            if error:
                errori.append(f"- {label} ({col_name}) = '{valore}': {error}")
            # Mostra il valore completo anche se più lungo del massimo, così resta evidenziato
            self.fields[col_name].setMaxLength(max(max_len, len(valore)))

        for col_name, valore in valori.items():
            if col_name in self.fields and valore:
                self.fields[col_name].setText(valore)

        if errori:
            QMessageBox.warning(
                self, "Dati SAP non conformi",
                f"I seguenti valori letti dalla sede tecnica '{tplnr}' non rispettano le regole:\n\n"
                + "\n".join(errori)
                + "\n\nCorreggere i campi evidenziati prima di procedere."
            )


# Classe per gestire la selezione del tipo di inverter
class InverterSelectionDialog(QDialog):

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Selezione Tipo di Inverter")
        self.resize(400, 200)
        
        # Layout principale
        layout = QVBoxLayout(self)
        
        # Label di istruzione
        instruction_label = QLabel("Seleziona il tipo di inverter utilizzato per questo impianto solare:")
        layout.addWidget(instruction_label)
        
        # Gruppo di radio button
        self.button_group = QButtonGroup(self)
        
        # Opzione 1: Central Inverter
        self.rb_central = QRadioButton("Central Inverter")
        self.button_group.addButton(self.rb_central, 1)
        layout.addWidget(self.rb_central)
        
        # Opzione 2: String Inverter
        self.rb_string = QRadioButton("String Inverter")
        self.button_group.addButton(self.rb_string, 2)
        layout.addWidget(self.rb_string)
        
        # Opzione 3: Inverter Module
        self.rb_module = QRadioButton("Inverter Module")
        self.button_group.addButton(self.rb_module, 3)
        layout.addWidget(self.rb_module)
        
        # Button box standard (OK/Cancel)
        button_box = QDialogButtonBox(QDialogButtonBox.Ok | QDialogButtonBox.Cancel)
        button_box.accepted.connect(self.accept)
        button_box.rejected.connect(self.reject)
        layout.addWidget(button_box)
        
        # Seleziona il primo radio button di default
        self.rb_central.setChecked(True)
    
    def get_selected_inverter_type(self):
        """Restituisce il tipo di inverter selezionato"""
        id = self.button_group.checkedId()
        if id == 1:
            return "Central Inverter"
        elif id == 2:
            return "String Inverter"
        elif id == 3:
            return "Inverter Module"
        else:
            return None  # Nessuna selezione (non dovrebbe accadere)

def main():
    app = QApplication(sys.argv)
    window = MainWindow()
    window.show()
    sys.exit(app.exec_())

if __name__ == '__main__':
    main()