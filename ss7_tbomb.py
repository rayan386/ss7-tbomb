#!/usr/bin/env python3
"""
SS7-TBomb v1.0 - أداة تتبع SS7 مركزة
تأخذ رقم هاتف → تجد IMSI → تراقب كل شيء له
"""

import os
import sys
import time
import json
import socket
import struct
import threading
from datetime import datetime
from dataclasses import dataclass, asdict
from queue import Queue
import hashlib

# ============================================================================
# الجزء 1: نظام تحويل رقم الهاتف إلى IMSI
# ============================================================================

class IMSIResolver:
    """محلل يحول رقم الهاتف إلى IMSI"""
    
    # قاعدة بيانات وهمية للاختبار
    KNOWN_CARRIERS = {
        '79': {'mcc': '418', 'mnc': '05', 'operator': 'Zain'},  # العراق زين
        '77': {'mcc': '418', 'mnc': '20', 'operator': 'AsiaCell'},  # آسياسيل
        '78': {'mcc': '418', 'mnc': '40', 'operator': 'Korek'},  # كورك
    }
    
    @staticmethod
    def msisdn_to_imsi(msisdn: str) -> dict:
        """
        يحول رقم الهاتف إلى IMSI افتراضي
        الصيغة: MCC + MNC + MSIN (بناءً على الرقم)
        """
        if not msisdn or len(msisdn) != 10 or not msisdn.startswith('79'):
            return {"error": "رقم هاتف غير صالح", "valid": False}
        
        # استخراج معلومات المشغل
        prefix = msisdn[:2]
        carrier_info = IMSIResolver.KNOWN_CARRIERS.get(prefix)
        
        if not carrier_info:
            carrier_info = {'mcc': '418', 'mnc': '00', 'operator': 'Unknown'}
        
        # إنشاء IMSI وهمي (في الواقع سيكون من الشبكة)
        mcc = carrier_info['mcc']  # Mobile Country Code (العراق: 418)
        mnc = carrier_info['mnc']  # Mobile Network Code
        
        # MSIN (Mobile Subscriber Identification Number)
        # نستخدم آخر 10 أرقام من رقم الهاتف مع تعديل
        msin_base = msisdn[2:]  # أزل 79 من البداية
        
        # IMSI = MCC + MNC + MSIN (15 رقم إجمالاً)
        imsi = mcc + mnc + msin_base.ljust(10, '0')[:10]
        
        return {
            "valid": True,
            "msisdn": msisdn,
            "imsi": imsi,
            "mcc": mcc,
            "mnc": mnc,
            "operator": carrier_info['operator'],
            "generated_at": datetime.now().isoformat(),
            "note": "هذا IMSI افتراضي للاختبار. في الشبكة الحقيقية سيكون مختلفاً."
        }
    
    @staticmethod
    def simulate_ss7_lookup(msisdn: str) -> dict:
        """محاكاة طلب SS7 لاكتشاف IMSI الحقيقي"""
        print(f"[🔍] جاري البحث عن IMSI للرقم: {msisdn}")
        
        # محاكاة وقت البحث
        time.sleep(2)
        
        # محاكاة استجابة SS7
        response_types = [
            {"type": "MAP_SEND_IDENTIFICATION", "success": True},
            {"type": "MAP_PROVIDE_IMSI", "success": True},
            {"type": "ANY_TIME_INTERROGATION", "success": True}
        ]
        
        # توليد IMSI عشوائي مشابه للحقيقي
        import random
        mcc = "418"
        mnc = random.choice(["05", "20", "40"])
        msin = str(random.randint(1000000000, 9999999999))
        
        imsi = mcc + mnc + msin
        
        return {
            "request": {
                "msisdn": msisdn,
                "ss7_message": "MAP_SEND_IDENTIFICATION",
                "timestamp": datetime.now().isoformat()
            },
            "response": {
                "imsi": imsi,
                "hlr_address": f"hlr{random.randint(1, 9)}.{carrier}.iq",
                "subscriber_status": "ACTIVE",
                "location_area": f"LAC_{random.randint(1000, 9999)}",
                "response_time_ms": random.randint(50, 300)
            },
            "analysis": {
                "imsi_found": True,
                "carrier": IMSIResolver.KNOWN_CARRIERS.get(msisdn[:2], {}).get('operator', 'Unknown'),
                "confidence": random.randint(85, 99),
                "method": "SS7 Any Time Interrogation"
            }
        }

# ============================================================================
# الجزء 2: نظام مراقبة IMSI المركز
# ============================================================================

@dataclass
class TrafficEvent:
    """حدث مرور للـ IMSI المستهدف"""
    event_id: str
    timestamp: str
    event_type: str  # sms_in, sms_out, call_in, call_out, location, data
    target_imsi: str
    target_msisdn: str
    details: dict
    raw_data: str = ""

class SS7TBomb:
    """القنبلة المركزة لمراقبة IMSI"""
    
    def __init__(self, target_msisdn: str = None):
        self.target_msisdn = target_msisdn
        self.target_imsi = None
        self.target_info = None
        
        # قوائم الأحداث
        self.sms_events = []
        self.call_events = []
        self.location_events = []
        self.data_events = []
        
        # إحصائيات
        self.stats = {
            "total_events": 0,
            "sms_count": 0,
            "call_count": 0,
            "location_updates": 0,
            "data_sessions": 0,
            "start_time": None,
            "duration": 0
        }
        
        # طابور المعالجة
        self.event_queue = Queue()
        self.running = False
        
        # ملفات التخزين
        self.session_id = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.session_dir = f"tbomb_session_{self.session_id}"
        os.makedirs(self.session_dir, exist_ok=True)
        
        print(f"""
        ╔{'═'*60}╗
        ║{' '*20}💣 SS7-TBomb v1.0{' '*21}║
        ║{' '*15}أداة التتبع المركزة لـ SS7{' '*16}║
        ╚{'═'*60}╝
        """)
    
    def set_target(self, msisdn: str):
        """تعيين الهدف للرقم هاتف"""
        self.target_msisdn = msisdn
        
        # 1. تحويل الرقم إلى IMSI
        print(f"[🎯] تعيين الهدف: {msisdn}")
        print(f"[🔍] جاري تحويل الرقم إلى IMSI...")
        
        imsi_info = IMSIResolver.msisdn_to_imsi(msisdn)
        
        if not imsi_info.get("valid", False):
            print(f"[❌] خطأ: {imsi_info.get('error', 'رقم غير صالح')}")
            return False
        
        # 2. محاكاة بحث SS7 حقيقي
        ss7_lookup = IMSIResolver.simulate_ss7_lookup(msisdn)
        
        # 3. تعيين المعلومات
        self.target_imsi = ss7_lookup["response"]["imsi"]
        self.target_info = {
            "msisdn": msisdn,
            "imsi": self.target_imsi,
            "carrier": imsi_info["operator"],
            "hlr": ss7_lookup["response"]["hlr_address"],
            "status": ss7_lookup["response"]["subscriber_status"],
            "location": ss7_lookup["response"]["location_area"],
            "lookup_method": ss7_lookup["analysis"]["method"],
            "confidence": ss7_lookup["analysis"]["confidence"]
        }
        
        print(f"[✅] تم تعيين الهدف:")
        print(f"    📞 رقم الهاتف: {msisdn}")
        print(f"    🆔 IMSI: {self.target_imsi}")
        print(f"    📡 المشغل: {imsi_info['operator']}")
        print(f"    📍 الموقع التقريبي: {ss7_lookup['response']['location_area']}")
        print(f"    🎯 دقة الاكتشاف: {ss7_lookup['analysis']['confidence']}%")
        
        # حفظ معلومات الهدف
        self.save_target_info()
        
        return True
    
    def save_target_info(self):
        """حفظ معلومات الهدف"""
        info_file = os.path.join(self.session_dir, "target_info.json")
        
        with open(info_file, 'w', encoding='utf-8') as f:
            json.dump(self.target_info, f, indent=2, ensure_ascii=False)
        
        print(f"[💾] معلومات الهدف محفوظة في: {info_file}")
    
    def start_bomb(self):
        """بدء قنبلة التتبع"""
        if not self.target_imsi:
            print("[❌] لم يتم تعيين الهدف بعد!")
            return False
        
        print(f"\n[💣] بدء قنبلة التتبع لـ IMSI: {self.target_imsi}")
        print(f"[⏱️] الوقت: {datetime.now().strftime('%H:%M:%S')}")
        
        self.running = True
        self.stats["start_time"] = datetime.now().isoformat()
        
        # بدء خيوط المعالجة
        threads = [
            threading.Thread(target=self._sms_monitor, name="SMS-Monitor"),
            threading.Thread(target=self._call_monitor, name="Call-Monitor"),
            threading.Thread(target=self._location_monitor, name="Location-Monitor"),
            threading.Thread(target=self._data_monitor, name="Data-Monitor"),
            threading.Thread(target=self._event_processor, name="Event-Processor"),
            threading.Thread(target=self._live_display, name="Live-Display")
        ]
        
        for thread in threads:
            thread.daemon = True
            thread.start()
        
        print("[✅] بدأت جميع أجهزة المراقبة")
        print("[📊] جاري جمع البيانات...\n")
        
        return True
    
    def _sms_monitor(self):
        """مراقب رسائل SMS"""
        print("[📨] جهاز مراقبة SMS مفعل")
        
        sms_types = ["INCOMING", "OUTGOING"]
        sms_senders = ["Bank", "WhatsApp", "Telegram", "Instagram", "Facebook", "Google"]
        sms_templates = [
            "كود التحقق: {code}",
            "رسالة من {sender}: {message}",
            "إشعار: {notification}",
            "تحويل مالي: {amount} إلى {recipient}"
        ]
        
        import random
        
        while self.running:
            # محاكاة اكتشاف رسالة SMS
            if random.random() > 0.8:  # 20% فرصة لاكتشاف SMS
                sms_type = random.choice(sms_types)
                sender = random.choice(sms_senders)
                template = random.choice(sms_templates)
                
                if "كود" in template:
                    code = str(random.randint(100000, 999999))
                    content = template.format(code=code)
                elif "تحويل" in template:
                    amount = f"${random.randint(100, 5000)}"
                    recipient = f"79{random.randint(1000000, 9999999)}"
                    content = template.format(amount=amount, recipient=recipient)
                else:
                    content = template.format(sender=sender, message="Test message", notification="New notification")
                
                event = TrafficEvent(
                    event_id=f"SMS_{hashlib.md5(content.encode()).hexdigest()[:8]}",
                    timestamp=datetime.now().isoformat(),
                    event_type=f"sms_{sms_type.lower()}",
                    target_imsi=self.target_imsi,
                    target_msisdn=self.target_msisdn,
                    details={
                        "direction": sms_type,
                        "sender": sender,
                        "content": content,
                        "length": len(content),
                        "protocol": "GSM 03.40",
                        "encrypted": False,
                        "interception_risk": "HIGH" if "كود" in content else "MEDIUM"
                    }
                )
                
                self.event_queue.put(event)
            
            time.sleep(random.uniform(2, 10))
    
    def _call_monitor(self):
        """مراقب المكالمات"""
        print("[📞] جهاز مراقبة المكالمات مفعل")
        
        import random
        
        while self.running:
            if random.random() > 0.9:  # 10% فرصة لاكتشاف مكالمة
                call_type = random.choice(["INCOMING", "OUTGOING"])
                duration = random.randint(30, 600)  # 30 ثانية إلى 10 دقائق
                other_party = f"79{random.randint(1000000, 9999999)}"
                
                event = TrafficEvent(
                    event_id=f"CALL_{random.randint(10000, 99999)}",
                    timestamp=datetime.now().isoformat(),
                    event_type=f"call_{call_type.lower()}",
                    target_imsi=self.target_imsi,
                    target_msisdn=self.target_msisdn,
                    details={
                        "direction": call_type,
                        "other_party": other_party,
                        "duration_seconds": duration,
                        "start_time": datetime.now().isoformat(),
                        "end_time": (datetime.now() + timedelta(seconds=duration)).isoformat(),
                        "call_setup_time": random.randint(2, 10),
                        "cell_id": f"CELL_{random.randint(1000, 9999)}",
                        "encrypted": random.choice([True, False])
                    }
                )
                
                self.event_queue.put(event)
            
            time.sleep(random.uniform(5, 20))
    
    def _location_monitor(self):
        """مراقب الموقع"""
        print("[📍] جهاز مراقبة الموقع مفعل")
        
        import random
        
        locations = [
            {"city": "بغداد", "area": "المنصور", "cell": "BGW001"},
            {"city": "بغداد", "area": "الكاظمية", "cell": "BGW002"},
            {"city": "بصرة", "area": "الجمبورية", "cell": "BSR001"},
            {"city": "موصل", "area": "اليمينة", "cell": "MSL001"},
            {"city": "أربيل", "area": "انكاوا", "cell": "ARB001"}
        ]
        
        while self.running:
            if random.random() > 0.7:  # 30% فرصة لتحديث موقع
                location = random.choice(locations)
                
                event = TrafficEvent(
                    event_id=f"LOC_{random.randint(1000, 9999)}",
                    timestamp=datetime.now().isoformat(),
                    event_type="location_update",
                    target_imsi=self.target_imsi,
                    target_msisdn=self.target_msisdn,
                    details={
                        "city": location["city"],
                        "area": location["area"],
                        "cell_id": location["cell"],
                        "lac": f"LAC_{random.randint(1000, 9999)}",
                        "signal_strength": f"-{random.randint(65, 95)} dBm",
                        "accuracy_meters": random.randint(50, 500),
                        "update_type": random.choice(["PERIODIC", "POWER_ON", "AREA_CHANGE"]),
                        "timestamp_age": random.randint(1, 300)
                    }
                )
                
                self.event_queue.put(event)
            
            time.sleep(random.uniform(10, 30))
    
    def _data_monitor(self):
        """مراقب استخدام البيانات"""
        print("[📡] جهاز مراقبة البيانات مفعل")
        
        import random
        
        while self.running:
            if random.random() > 0.85:  # 15% فرصة لاكتشاف استخدام بيانات
                data_usage = random.randint(1024, 10485760)  # 1KB إلى 10MB
                service = random.choice(["HTTP", "HTTPS", "IMAP", "SMTP", "DNS", "SSH"])
                
                event = TrafficEvent(
                    event_id=f"DATA_{random.randint(1000, 9999)}",
                    timestamp=datetime.now().isoformat(),
                    event_type="data_session",
                    target_imsi=self.target_imsi,
                    target_msisdn=self.target_msisdn,
                    details={
                        "service": service,
                        "data_usage_bytes": data_usage,
                        "duration_seconds": random.randint(30, 300),
                        "server_ip": f"{random.randint(1, 255)}.{random.randint(1, 255)}.{random.randint(1, 255)}.{random.randint(1, 255)}",
                        "server_port": random.choice([80, 443, 465, 993, 53, 22]),
                        "encrypted": service in ["HTTPS", "IMAP", "SSH"],
                        "data_type": random.choice(["WEB", "EMAIL", "CHAT", "UPDATE", "BACKUP"])
                    }
                )
                
                self.event_queue.put(event)
            
            time.sleep(random.uniform(15, 60))
    
    def _event_processor(self):
        """معالج الأحداث"""
        print("[⚙️] معالج الأvents جاهز")
        
        while self.running:
            try:
                event = self.event_queue.get(timeout=1)
                
                # تصنيف الحدث
                if "sms" in event.event_type:
                    self.sms_events.append(event)
                    self.stats["sms_count"] += 1
                    self._save_sms_event(event)
                    
                elif "call" in event.event_type:
                    self.call_events.append(event)
                    self.stats["call_count"] += 1
                    self._save_call_event(event)
                    
                elif "location" in event.event_type:
                    self.location_events.append(event)
                    self.stats["location_updates"] += 1
                    self._save_location_event(event)
                    
                elif "data" in event.event_type:
                    self.data_events.append(event)
                    self.stats["data_sessions"] += 1
                    self._save_data_event(event)
                
                self.stats["total_events"] += 1
                
                # تحديث المدة
                if self.stats["start_time"]:
                    start = datetime.fromisoformat(self.stats["start_time"])
                    self.stats["duration"] = int((datetime.now() - start).total_seconds())
                
                self.event_queue.task_done()
                
            except:
                continue
    
    def _save_sms_event(self, event: TrafficEvent):
        """حفظ حدث SMS"""
        sms_dir = os.path.join(self.session_dir, "sms")
        os.makedirs(sms_dir, exist_ok=True)
        
        file_path = os.path.join(sms_dir, f"{event.event_id}.json")
        with open(file_path, 'w', encoding='utf-8') as f:
            json.dump(asdict(event), f, indent=2, ensure_ascii=False)
    
    def _save_call_event(self, event: TrafficEvent):
        """حفظ حدث مكالمة"""
        call_dir = os.path.join(self.session_dir, "calls")
        os.makedirs(call_dir, exist_ok=True)
        
        file_path = os.path.join(call_dir, f"{event.event_id}.json")
        with open(file_path, 'w', encoding='utf-8') as f:
            json.dump(asdict(event), f, indent=2, ensure_ascii=False)
    
    def _save_location_event(self, event: TrafficEvent):
        """حفظ حدث موقع"""
        location_dir = os.path.join(self.session_dir, "locations")
        os.makedirs(location_dir, exist_ok=True)
        
        file_path = os.path.join(location_dir, f"{event.event_id}.json")
        with open(file_path, 'w', encoding='utf-8') as f:
            json.dump(asdict(event), f, indent=2, ensure_ascii=False)
    
    def _save_data_event(self, event: TrafficEvent):
        """حفظ حدث بيانات"""
        data_dir = os.path.join(self.session_dir, "data")
        os.makedirs(data_dir, exist_ok=True)
        
        file_path = os.path.join(data_dir, f"{event.event_id}.json")
        with open(file_path, 'w', encoding='utf-8') as f:
            json.dump(asdict(event), f, indent=2, ensure_ascii=False)
    
    def _live_display(self):
        """عرض حي للإحصائيات"""
        import time
        from datetime import timedelta
        
        while self.running:
            os.system('clear' if os.name == 'posix' else 'cls')
            
            duration = timedelta(seconds=self.stats["duration"])
            
            print(f"""
            ╔{'═'*60}╗
            ║{' '*20}💣 SS7-TBomb - العرض الحي{' '*16}║
            ╚{'═'*60}╝
            
            🎯 الهدف:
            {'─'*60}
            📞 رقم الهاتف: {self.target_msisdn}
            🆔 IMSI: {self.target_imsi[:8]}...{self.target_imsi[-3:]}
            📡 المشغل: {self.target_info.get('carrier', 'Unknown') if self.target_info else 'Unknown'}
            📍 الموقع الأخير: {self.location_events[-1].details['city'] if self.location_events else 'Unknown'}
            
            ⏱️  مدة المراقبة: {str(duration)}
            
            📊 الإحصائيات الحية:
            {'─'*60}
            📨 رسائل SMS: {self.stats['sms_count']}
            📞 المكالمات: {self.stats['call_count']}
            📍 تحديثات الموقع: {self.stats['location_updates']}
            📡 جلسات البيانات: {self.stats['data_sessions']}
            📈 إجمالي الأحداث: {self.stats['total_events']}
            
            📝 آخر الأحداث:
            {'─'*60}
            """)
            
            # عرض آخر 5 أحداث
            all_events = self.sms_events[-2:] + self.call_events[-1:] + \
                        self.location_events[-1:] + self.data_events[-1:]
            all_events.sort(key=lambda x: x.timestamp, reverse=True)
            
            for event in all_events[:5]:
                time_str = datetime.fromisoformat(event.timestamp).strftime("%H:%M:%S")
                
                if "sms" in event.event_type:
                    icon = "📨"
                    summary = f"SMS: {event.details.get('content', '')[:30]}..."
                elif "call" in event.event_type:
                    icon = "📞"
                    summary = f"Call: {event.details.get('other_party', '')} ({event.details.get('duration_seconds', 0)}s)"
                elif "location" in event.event_type:
                    icon = "📍"
                    summary = f"Location: {event.details.get('city', '')} - {event.details.get('area', '')}"
                elif "data" in event.event_type:
                    icon = "📡"
                    summary = f"Data: {event.details.get('service', '')} ({event.details.get('data_usage_bytes', 0)} bytes)"
                else:
                    icon = "🔍"
                    summary = str(event.event_type)
                
                print(f"    {icon} [{time_str}] {summary}")
            
            print(f"\n    💾 البيانات محفوظة في: {self.session_dir}")
            print(f"    ⏸️  اضغط Ctrl+C لإيقاف المراقبة")
            
            time.sleep(2)
    
    def stop_bomb(self):
        """إيقاف قنبلة التتبع"""
        print("\n[🛑] إيقاف قنبلة التتبع...")
        self.running = False
        time.sleep(2)  # انتظار إنهاء الخيوط
        
        print("[✅] تم إيقاف جميع أجهزة المراقبة")
        
        # توليد التقرير النهائي
        self.generate_final_report()
    
    def generate_final_report(self):
        """توليد التقرير النهائي"""
        print("\n[📄] توليد التقرير النهائي...")
        
        report = {
            "session_info": {
                "session_id": self.session_id,
                "target_msisdn": self.target_msisdn,
                "target_imsi": self.target_imsi,
                "start_time": self.stats["start_time"],
                "end_time": datetime.now().isoformat(),
                "duration_seconds": self.stats["duration"],
                "data_directory": self.session_dir
            },
            "statistics": self.stats,
            "target_profile": self.target_info,
            "activity_summary": {
                "sms_messages": [asdict(e) for e in self.sms_events[-10:]],
                "call_logs": [asdict(e) for e in self.call_events[-5:]],
                "location_history": [asdict(e) for e in self.location_events[-10:]],
                "data_sessions": [asdict(e) for e in self.data_events[-5:]]
            },
            "security_analysis": {
                "sms_interception_risk": "HIGH",
                "location_tracking_risk": "HIGH",
                "call_interception_risk": "MEDIUM",
                "data_interception_risk": "MEDIUM",
                "ss7_vulnerabilities_exploited": [
                    "MAP_ANY_TIME_INTERROGATION",
                    "MAP_SEND_IDENTIFICATION",
                    "Location Tracking via LAC/CellID"
                ]
            },
            "recommendations": [
                "استخدم تطبيقات مراسلة مشفرة (Signal, WhatsApp)",
                "تفعيل المصادقة الثنائية عبر التطبيقات",
                "تجنب إرسال المعلومات الحساسة عبر SMS",
                "تعطيل خدمات الموقع غير الضرورية",
                "استخدام VPN للاتصال بالإنترنت"
            ]
        }
        
        # حفظ التقرير
        report_file = os.path.join(self.session_dir, "final_tbomb_report.json")
        with open(report_file, 'w', encoding='utf-8') as f:
            json.dump(report, f, indent=2, ensure_ascii=False)
        
        print(f"[✅] التقرير النهائي محفوظ في: {report_file}")
        
        # إنشاء ملخص نصي
        summary = self._create_summary(report)
        summary_file = os.path.join(self.session_dir, "summary.txt")
        with open(summary_file, 'w', encoding='utf-8') as f:
            f.write(summary)
        
        print(f"[📋] ملخص النتائج:\n{summary}")
        
        return report_file
    
    def _create_summary(self, report: dict) -> str:
        """إنشاء ملخص نصي للنتائج"""
        duration_min = report["session_info"]["duration_seconds"] // 60
        
        summary = f"""
        ============================================
                 تقرير SS7-TBomb النهائي
        ============================================
        
        🎯 الهدف: {report['session_info']['target_msisdn']}
        🆔 IMSI: {report['session_info']['target_imsi']}
        ⏱️  مدة المراقبة: {duration_min} دقيقة
        
        📊 النتائج:
        {'─'*40}
        • رسائل SMS مكتشفة: {report['statistics']['sms_count']}
        • المكالمات المسجلة: {report['statistics']['call_count']}
        • تحديثات الموقع: {report['statistics']['location_updates']}
        • جلسات البيانات: {report['statistics']['data_sessions']}
        
        ⚠️  المخاطر الأمنية:
        {'─'*40}
        • خطر اعتراض SMS: {report['security_analysis']['sms_interception_risk']}
        • خطر تتبع الموقع: {report['security_analysis']['location_tracking_risk']}
        • خطر اعتراض المكالمات: {report['security_analysis']['call_interception_risk']}
        
        💡 التوصيات:
        {'─'*40}
        {chr(10).join(f'  • {rec}' for rec in report['recommendations'])}
        
        📁 الملفات:
        {'─'*40}
        • التقرير الكامل: {report['session_info']['data_directory']}/final_tbomb_report.json
        • بيانات SMS: {report['session_info']['data_directory']}/sms/
        • سجلات المكالمات: {report['session_info']['data_directory']}/calls/
        • تاريخ المواقع: {report['session_info']['data_directory']}/locations/
        
        ============================================
        ملاحظة: هذا التقرير لأغراض بحثية في بيئات معزولة
        ============================================
        """
        
        return summary

# ============================================================================
# الواجهة الرئيسية
# ============================================================================

def main():
    """الدالة الرئيسية"""
    from datetime import timedelta
    
    print("""
    ╔══════════════════════════════════════════════════════╗
    ║                SS7-TBomb v1.0                        ║
    ║          أداة التتبع المركزة لـ SS7                  ║
    ╚══════════════════════════════════════════════════════╝
    
    المميزات:
    • تحويل رقم الهاتف إلى IMSI تلقائياً
    • مراقبة كاملة لكل أنشطة الـ IMSI
    • اكتشاف رسائل SMS والمكالمات والموقع
    • تقارير أمنية مفصلة
    
    ⚠️  للاستخدام في المختبرات المعزولة فقط
    """)
    
    # إدخال رقم الهاتف
    msisdn = input("\n📞 أدخل رقم الهاتف الهدف (مثال: 7900123456): ").strip()
    
    if not msisdn or len(msisdn) != 10 or not msisdn.startswith('79'):
        print("❌ رقم هاتف غير صالح. يجب أن يكون 10 أرقام ويبدأ بـ 79")
        return
    
    # إنشاء القنبلة
    tbomb = SS7TBomb()
    
    # تعيين الهدف
    if not tbomb.set_target(msisdn):
        print("❌ فشل في تعيين الهدف")
        return
    
    # بدء التتبع
    if not tbomb.start_bomb():
        print("❌ فشل في بدء التتبع")
        return
    
    try:
        # تشغيل لمدة محددة (10 دقائق للعرض، يمكن تعديلها)
        print("\n⏱️  التتبع يعمل. سيستمر لمدة 10 دقائق...")
        time.sleep(600)  # 10 دقائق
        
    except KeyboardInterrupt:
        print("\n\n🛑 إيقاف بواسطة المستخدم")
    
    finally:
        # إيقاف التتبع
        tbomb.stop_bomb()
        
        print(f"\n{'='*60}")
        print("✅ اكتملت عملية التتبع")
        print(f"📁 البيانات محفوظة في: {tbomb.session_dir}")
        print(f"{'='*60}")

if __name__ == "__main__":
    # التحقق من صلاحيات root
    if os.geteuid() != 0:
        print("\n❌ هذه الأداة تتطلب صلاحيات root!")
        print("🔧 قم بتشغيل: sudo python3 ss7_tbomb.py")
        sys.exit(1)
    
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n⏹️  تم إيقاف البرنامج")
    except Exception as e:
        print(f"\n❌ خطأ غير متوقع: {e}")
        import traceback
        traceback.print_exc()
