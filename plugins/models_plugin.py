# plugins/custom_view_plugin.py
from airflow.plugins_manager import AirflowPlugin
from flask import Blueprint, jsonify
from flask_appbuilder import BaseView, expose

# Create a Blueprint
custom_bp = Blueprint(
    'custom_bp',
    __name__,
    url_prefix='/custom'
)

@custom_bp.route('/endpoint/<string:id>', methods=['GET'])
def get_endpoint(id):
    """Endpoint with path parameter id"""
    # Your logic here
    return jsonify({
        'id': id,
        'message': f'Received ID: {id}',
        'status': 'success'
    })

@custom_bp.route('/process/<int:task_id>', methods=['POST'])
def process_task(task_id):
    """Endpoint with integer path parameter"""
    data = request.get_json()
    # Process with task_id
    return jsonify({
        'task_id': task_id,
        'data': data,
        'status': 'processed'
    })

# Create a View for Airflow UI integration
class CustomView(BaseView):
    route_base = "/customview"
    
    @expose('/<string:id>')
    def show(self, id):
        return self.render_template(
            'custom_template.html',
            id=id,
            data=f"Processing ID: {id}"
        )

# Define the plugin
class CustomPlugin(AirflowPlugin):
    name = 'custom_endpoints'
    flask_blueprints = [custom_bp]
    appbuilder_views = [{
        "name": "Custom View",
        "category": "Custom",
        "view": CustomView()
    }]