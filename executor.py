#!/usr/bin/env python3

import json
import os
import socket
import subprocess
import time
from pathlib import Path
from typing import Dict, Any, List

import appdirs
import paho.mqtt.client as mqtt

class Executor:
    """
    A generic, configuration-driven MQTT command executor.
    """

    def __init__(self):
        self.config = self._load_config()
        self.topic_mappings = self._load_topic_mappings()
        
        self.executor_id = self.config.get("executor_id")
        if not self.executor_id:
            print("[!] ERROR: 'executor_id' must be defined in config.json.")
            exit(1)

        self.resolved_topic_mappings = {
            topic.format(executor_id=self.executor_id): rule
            for topic, rule in self.topic_mappings.items()
        }

        client_userdata = {"instance": self}
        self.client = mqtt.Client(
            client_id=f"utms_executor_{self.executor_id}", 
            userdata=client_userdata
        )

        self._setup_callbacks()
        self._setup_lwt()

    def _load_config(self) -> Dict[str, Any]:
        """Loads the main executor identity config (config.json)."""
        config_dir = Path(appdirs.user_config_dir("utms", "utms")) / "executor"
        config_path = config_dir / "config.json"
        print(f"[*] Loading executor config from: {config_path}")
        return self._load_json_file(config_path, "Executor config")

    def _load_topic_mappings(self) -> Dict[str, Any]:
        """Loads the topic behavior config (topics.json)."""
        config_dir = Path(appdirs.user_config_dir("utms", "utms")) / "executor"
        topics_path = config_dir / "topics.json"
        print(f"[*] Loading topics config from: {topics_path}")
        return self._load_json_file(topics_path, "Topics config")

    def _load_json_file(self, path: Path, file_description: str) -> Dict[str, Any]:
        """A generic helper to load and parse a JSON file."""
        if not path.exists():
            print(f"[!] ERROR: {file_description} file not found at {path}")
            exit(1)
        try:
            with open(path, 'r') as f:
                return json.load(f)
        except json.JSONDecodeError as e:
            print(f"[!] ERROR: Failed to parse {file_description} file at {path}: {e}")
            exit(1)

    def _setup_callbacks(self):
        """Assigns the MQTT client callbacks to the class methods."""
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message
        self.client.on_disconnect = self._on_disconnect

    def _setup_lwt(self):
        """Sets up the Last Will and Testament for this executor."""
        lwt_topic = "utms/executors/registration"
        lwt_payload = json.dumps({"executor_id": self.executor_id, "status": "offline"})
        self.client.will_set(lwt_topic, payload=lwt_payload, qos=1, retain=True)

    @staticmethod
    def _run_command(cmd: Any, as_shell: bool = False, is_blocking: bool = True):
        """
        Runs a command, either blocking (run) or non-blocking (Popen).
        """
        print(f"[*] EXECUTING (Blocking: {is_blocking}): {cmd}")
        
        if not is_blocking:
            try:
                subprocess.Popen(cmd, shell=as_shell, text=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                print("[+] Non-blocking command launched successfully.")
            except Exception as e:
                print(f"[!] Failed to launch non-blocking command: {e}")
            return
        try:
            result = subprocess.run(
                cmd, shell=as_shell, check=True, text=True, capture_output=True
            )
            print("[+] Blocking command finished successfully.")
            if result.stdout: print(f"    STDOUT: {result.stdout.strip()}")
            if result.stderr: print(f"    STDERR: {result.stderr.strip()}")
        except subprocess.CalledProcessError as e:
            print(f"[!] Command failed with exit code {e.returncode}: {e.cmd}")
            if e.stdout: print(f"    STDOUT: {e.stdout.strip()}")
            if e.stderr: print(f"    STDERR: {e.stderr.strip()}")
        except Exception as e:
            print(f"[!] An unexpected error occurred during execution: {e}")

    @staticmethod
    def _on_connect(client, userdata, flags, rc):
        instance: "Executor" = userdata["instance"]
        if rc == 0:
            print(f"[+] Connected to MQTT Broker at {instance.config['mqtt_broker']}.")
            for topic in instance.resolved_topic_mappings.keys():
                client.subscribe(topic)
                print(f"[+] Subscribed to: {topic}")
            registration_topic = "utms/executors/registration"
            registration_payload = json.dumps({
                "executor_id": instance.executor_id, "hostname": socket.gethostname(),
                "status": "online", "timestamp": time.time()
            })
            client.publish(registration_topic, registration_payload, retain=True)
            print(f"[+] Published registration to: {registration_topic}")
        else:
            print(f"[!] Failed to connect, return code {rc}")
    
    @staticmethod
    def _on_disconnect(client, userdata, rc):
        """Static callback for when the client disconnects."""
        print(f"[!] Disconnected from MQTT Broker with code: {rc}. Paho-MQTT will handle reconnection.")
        
    @staticmethod
    def _on_message(client, userdata, msg):
        """
        Static callback that processes rules from the config.
        This version has the final, correct templating logic.
        """
        instance: "Executor" = userdata["instance"]
        
        matching_template = None
        for template in instance.topic_mappings:
            if template.format(executor_id=instance.executor_id) == msg.topic:
                matching_template = template
                break
        
        if not matching_template:
            print(f"[!] No rule found for topic '{msg.topic}'. Ignoring.")
            return

        rule = instance.topic_mappings[matching_template]
        
        print("-" * 20)
        print(f"[+] Received message on topic: {msg.topic}")

        try:
            payload = json.loads(msg.payload.decode())
            print(f"[+] Payload: {payload}")
            
            action_type = rule.get("action_type")
            is_blocking = rule.get("blocking", True)
            
            if action_type == "passthrough_shell":
                command = payload.get("command")
                if command and isinstance(command, str):
                    is_blocking_payload = payload.get("blocking", True)
                    if not isinstance(is_blocking_payload, bool):
                        print(f"[!] WARNING: 'blocking' key in payload is not a boolean. Defaulting to True.")
                        is_blocking_payload = True
                    instance._run_command(command, as_shell=True, is_blocking=is_blocking_payload)

            elif action_type == "json_payload_switch":
                key_to_check = rule.get("payload_key")
                value_received = payload.get(key_to_check)
                command = rule.get("commands", {}).get(value_received)
                if command and isinstance(command, list):
                    instance._run_command(command, as_shell=False, is_blocking=is_blocking)

            elif action_type == "json_payload_template":
                template: List[str] = rule.get("command_template", [])
                command: List[str] = []
                
                for part in template:
                    formatted_part = str(part)
                    for key, value in payload.items():
                        placeholder = f"{{{key}}}"
                        if placeholder in formatted_part:
                            formatted_part = formatted_part.replace(placeholder, str(value))
                    if '{' not in formatted_part and '}' not in formatted_part:
                        command.append(formatted_part)
                if command:
                    instance._run_command(command, as_shell=False, is_blocking=is_blocking)
            elif action_type == "raw_payload_command":
                command = rule.get("command", [])
                if command and isinstance(command, list):
                    full_command = command + [msg.payload.decode()]
                    instance._run_command(full_command, as_shell=False, is_blocking=is_blocking)

        except json.JSONDecodeError:
            print(f"[!] Received malformed JSON: {msg.payload.decode()}")
        except Exception as e:
            print(f"[!] Error in on_message handler: {e}")

    def run(self):
        print(f"[*] Starting UTMS Executor '{self.executor_id}'...")
        try:
            self.client.connect(self.config['mqtt_broker'], self.config['mqtt_port'], 60)
        except Exception as e:
            print(f"[!] Could not connect to MQTT Broker: {e}")
        self.client.loop_forever()

if __name__ == "__main__":
    executor = Executor()
    executor.run()
