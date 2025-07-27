"""
Copyright (C) 2025  Fabio Mazza
This Source Code Form is subject to the terms of the Mozilla Public
License, v. 2.0. If a copy of the MPL was not distributed with this
file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""

import holidays
from datetime import date, timedelta

def get_torino_holidays(year, month):
    # Festività nazionali e regionali per il Piemonte
    it_holidays = holidays.IT(years=year, subdiv="PI")

    # Aggiungere la festività di San Giovanni Battista (24 giugno, patrono di Torino)
    torino_holidays = {date(year, 6, 24): "San Giovanni Battista (Patrono di Torino)"}

    # Unire le festività nazionali/regionali con quelle comunali
    all_holidays = {**it_holidays, **torino_holidays}

    # Filtrare solo quelle del mese richiesto
    holidays_in_month = {day: name for day, name in all_holidays.items() if day.month == month}

    return holidays_in_month

def get_saturdays_sundays(year, month):
    weekends = {}
    sabs =  {}
    doms = {}
    # Scorrere tutti i giorni del mese
    for day in range(1, 32):  # Massimo 31 giorni
        try:
            current_date = date(year, month, day)
            if current_date.weekday() == 5:  # Sabato
                weekends[current_date] = "Sabato"
            elif current_date.weekday() == 6:  # Domenica
                weekends[current_date] = "Domenica"
        except ValueError:
            break  # Se il giorno non esiste (es. 31 aprile), interrompe

    return weekends